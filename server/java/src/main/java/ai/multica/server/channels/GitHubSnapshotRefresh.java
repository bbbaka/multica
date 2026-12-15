package ai.multica.server.channels;

import ai.multica.server.DatabaseReads;
import ai.multica.server.DatabaseReads.Business;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.workers.ReplicaJob;
import com.fasterxml.jackson.databind.JsonNode;
import java.security.GeneralSecurityException;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/** Shared, bounded GitHub refresh queue. Only issue cards and active wakeups consume snapshots. */
@Component
public final class GitHubSnapshotRefresh {
    private static final Logger LOG = LoggerFactory.getLogger(GitHubSnapshotRefresh.class);
    static final SqlcQueries SQL = SqlcQueries.load("github_snapshot.sql");
    private static final String VIEW = SqlcQueries.load("github.sql").statement("ListPullRequestsByIssue");
    private static final String CHAT = SQL.statement("GetGitHubPRForRefresh", "workspace_id", "pr_number");
    private static final String BY_SHA = SQL.statement("ListGitHubPRNumbersByHeadSHA",
            "installation_id", "repo_owner", "repo_name", "head_sha");
    private static final String CONSUMED = SQL.statement("HasGitHubPRSnapshotConsumer");
    private static final String WATCHED = SQL.statement("ListConflictWatchedGitHubPRNumbersInRepo",
            "installation_id", "repo_owner", "repo_name", "pr_number");
    private static final int MAX_PENDING = 2048;
    private static final long[] BACKOFF = {30, 60, 120, 300};

    record Address(long installationId, String owner, String repo, int number) {
        Map<String, Object> params() {
            return Map.of("installation_id", installationId, "repo_owner", owner, "repo_name", repo, "pr_number", number);
        }

        static Address read(ResultSet rs) throws SQLException {
            return new Address(rs.getLong("installation_id"), rs.getString("repo_owner"),
                    rs.getString("repo_name"), rs.getInt("pr_number"));
        }
    }

    private final JdbcClient jdbc;
    private final DatabaseReads databaseReads;
    private final boolean configured;
    private final boolean enabled;
    private final Map<Address, Instant> pending = new LinkedHashMap<>();
    private final Set<Address> active = new LinkedHashSet<>();
    private final Map<Address, Integer> attempts = new HashMap<>();
    private final Map<Long, Instant> pauses = new HashMap<>();
    private final Map<String, Address> cursors = new HashMap<>();
    private final Map<Address, Instant> afterMerge = new LinkedHashMap<>();

    GitHubSnapshotRefresh(JdbcClient jdbc, DatabaseReads databaseReads, Environment env) {
        this.jdbc = jdbc;
        this.databaseReads = databaseReads;
        this.configured = hasCredentials(env);
        this.enabled = configured && env.getProperty("MULTICA_JAVA_WORKERS", Boolean.class, false);
    }

    private static boolean hasCredentials(Environment env) {
        if (env.getProperty("GITHUB_APP_ID", "").isBlank()) return false;
        String pem = env.getProperty("GITHUB_APP_PRIVATE_KEY", "");
        if (pem.isBlank()) return false;
        try {
            ChannelCryptoSupport.parseRsaPrivateKeyPem(pem);
            return true;
        } catch (GeneralSecurityException ignored) {
            LOG.warn("GitHub snapshot refresh disabled because the App private key is invalid");
            return false;
        }
    }

    // A read-only replica may render snapshots written by a separate worker process.
    public boolean configured() {
        return configured;
    }

    public boolean enabled() {
        return enabled;
    }

    public void onChatWakeup(UUID workspaceId, JsonNode condition) {
        if (!enabled || condition == null || !"pull_request".equals(condition.path("type").asText())
                || !"checks_finished".equals(condition.path("event").asText())) return;
        String[] repo = condition.path("repo").asText().split("/", -1);
        int number = condition.path("number").asInt();
        if (repo.length != 2 || repo[0].isBlank() || repo[1].isBlank() || number < 1) return;
        afterCommit(() -> jdbc.sql(CHAT).param("workspace_id", workspaceId).param("repo_owner", repo[0])
                .param("repo_name", repo[1]).param("pr_number", number).query(this::onWatchedView).list());
    }

    public void onIssueWakeup(UUID issueId, JsonNode condition) {
        if (!enabled || condition == null || !"pull_request".equals(condition.path("type").asText())
                || !Set.of("checks_finished", "conflicts").contains(condition.path("event").asText())) return;
        afterCommit(() -> jdbc.sql(VIEW).param("issue_id", issueId).query(this::onWatchedView).list());
    }

    private int onWatchedView(ResultSet rs, int index) throws SQLException {
        if (Set.of("open", "draft").contains(rs.getString("state"))) {
            Address address = staleView(rs);
            if (address != null) enqueue(address);
        }
        return index;
    }

    public void enqueueView(ResultSet rs) throws SQLException {
        if (!enabled) return;
        Address address = staleView(rs);
        if (address != null) afterCommit(() -> enqueue(address));
    }

    private static Address staleView(ResultSet rs) throws SQLException {
        String snapshotHead = rs.getString("snapshot_head_sha");
        Timestamp fetchedAt = rs.getTimestamp("snapshot_fetched_at");
        if (snapshotHead != null && !snapshotHead.isEmpty() && snapshotHead.equals(rs.getString("head_sha"))
                && fetchedAt != null && fetchedAt.toInstant().isAfter(Instant.now().minusSeconds(60))) return null;
        return Address.read(rs);
    }

    private static void afterCommit(Runnable action) {
        Runnable guarded = () -> {
            try {
                action.run();
            } catch (DataAccessException failure) {
                LOG.warn("GitHub snapshot candidate lookup failed ({})", failure.getClass().getSimpleName());
            }
        };
        if (TransactionSynchronizationManager.isActualTransactionActive()
                && TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override public void afterCommit() { guarded.run(); }
            });
        } else {
            guarded.run();
        }
    }

    void onCiEvent(JsonNode event) {
        if (!enabled) return;
        long installation = event.at("/installation/id").asLong();
        String owner = event.at("/repository/owner/login").asText("");
        String repo = event.at("/repository/name").asText("");
        if (installation <= 0 || owner.isEmpty() || repo.isEmpty()) return;
        Set<Integer> numbers = new LinkedHashSet<>();
        for (String key : List.of("check_suite", "check_run", "workflow_run")) {
            for (JsonNode pr : event.path(key).path("pull_requests")) {
                int number = pr.path("number").asInt();
                if (number > 0) numbers.add(number);
            }
        }
        if (numbers.isEmpty()) {
            for (String path : List.of("/sha", "/check_suite/head_sha", "/check_run/head_sha",
                    "/check_run/check_suite/head_sha", "/workflow_run/head_sha")) {
                String sha = event.at(path).asText("").strip();
                if (sha.isEmpty()) continue;
                numbers.addAll(jdbc.sql(BY_SHA).param("installation_id", installation)
                        .param("repo_owner", owner).param("repo_name", repo).param("head_sha", sha)
                        .query(Integer.class).list());
                break;
            }
        }
        numbers.forEach(number -> enqueueIfConsumed(new Address(installation, owner, repo, number)));
    }

    void onPullRequest(long installation, String owner, String repo, int number, boolean merged) {
        if (!enabled) return;
        Address address = new Address(installation, owner, repo, number);
        enqueueIfConsumed(address);
        if (merged) {
            for (int other : jdbc.sql(WATCHED).params(address.params()).query(Integer.class).list()) {
                Address watcher = new Address(installation, owner, repo, other);
                synchronized (this) {
                    schedule(watcher, Instant.now().plusSeconds(30));
                    if (afterMerge.size() < MAX_PENDING) afterMerge.put(watcher, Instant.now().plusSeconds(180));
                }
            }
        }
    }

    private void enqueueIfConsumed(Address address) {
        if (jdbc.sql(CONSUMED).params(address.params()).query(Boolean.class).single()) enqueue(address);
    }

    private synchronized void enqueue(Address address) {
        schedule(address, Instant.EPOCH);
    }

    private void schedule(Address address, Instant due) {
        if (pending.size() < MAX_PENDING || pending.containsKey(address)) {
            pending.merge(address, due, (old, candidate) -> old.isBefore(candidate) ? old : candidate);
        }
    }

    // While one request is in flight, repeated updates retain a single trailing refresh.
    synchronized Address next(Instant now) {
        if (!enabled || active.size() >= 12) return null;
        afterMerge.entrySet().removeIf(entry -> {
            if (entry.getValue().isAfter(now)) return false;
            schedule(entry.getKey(), now);
            return true;
        });
        pauses.values().removeIf(until -> !until.isAfter(now));
        var iterator = pending.entrySet().iterator();
        while (iterator.hasNext()) {
            var entry = iterator.next();
            Address address = entry.getKey();
            if (entry.getValue().isAfter(now) || pauses.containsKey(address.installationId())
                    || !active.add(address)) continue;
            iterator.remove();
            return address;
        }
        return null;
    }

    synchronized void finish(Address address, boolean chase, Duration rateLimit) {
        active.remove(address);
        if (rateLimit != null) {
            pauses.merge(address.installationId(), Instant.now().plus(rateLimit),
                    (old, candidate) -> old.isAfter(candidate) ? old : candidate);
        }
        int count = attempts.getOrDefault(address, 0);
        if (chase && count < 12 && pending.size() < MAX_PENDING) {
            attempts.put(address, count + 1);
            schedule(address, Instant.now().plusSeconds(BACKOFF[Math.min(count, BACKOFF.length - 1)]));
        } else {
            attempts.remove(address);
        }
    }

    @Bean
    ReplicaJob githubSnapshotWatchSweep() {
        return new ReplicaJob("github_snapshot_watch", Duration.ofMinutes(1), Duration.ofMinutes(1),
                Duration.ofSeconds(45), () -> {
                    sweep("ListStaleConflictWatchedGitHubPRs", 300);
                    sweep("ListStaleChecksWatchedGitHubPRs", 120);
                });
    }

    @Bean
    ReplicaJob githubSnapshotSweep() {
        return new ReplicaJob("github_snapshot_sweep", Duration.ofMinutes(10), Duration.ofMinutes(10),
                Duration.ofSeconds(45), () -> sweep("ListStaleUndecidedGitHubPRs", 600));
    }

    void sweep(String statement, int ttlSeconds) {
        if (!enabled) return;
        Address cursor;
        synchronized (this) {
            cursor = cursors.getOrDefault(statement, new Address(0, "", "", 0));
        }
        Function<JdbcClient, List<Address>> scan = db -> db.sql(SQL.statement(statement))
                .param("older_than", Timestamp.from(Instant.now().minusSeconds(ttlSeconds)))
                .param("after_installation_id", cursor.installationId()).param("after_repo_owner", cursor.owner())
                .param("after_repo_name", cursor.repo()).param("after_pr_number", cursor.number())
                .param("max_rows", 200).query((rs, i) -> Address.read(rs)).list();
        var candidates = "ListStaleChecksWatchedGitHubPRs".equals(statement)
                ? databaseReads.read(Business.GITHUB_PR_CHECKS_SWEEP, scan) : scan.apply(jdbc);
        candidates.forEach(this::enqueue);
        synchronized (this) {
            if (!candidates.isEmpty()) cursors.put(statement, candidates.getLast());
        }
    }
}
