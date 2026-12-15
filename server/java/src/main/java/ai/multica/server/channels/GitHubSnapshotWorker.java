package ai.multica.server.channels;

import ai.multica.server.DatabaseReads;
import ai.multica.server.DatabaseReads.Business;
import ai.multica.server.channels.GitHubSnapshotClient.Snapshot;
import ai.multica.server.channels.GitHubSnapshotRefresh.Address;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.workers.ReplicaJob;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

@Component
final class GitHubSnapshotWorker {
    private static final Logger LOG = LoggerFactory.getLogger(GitHubSnapshotWorker.class);
    private static final SqlcQueries SQL = GitHubSnapshotRefresh.SQL;
    private static final String ROWS = SQL.statement("ListGitHubPRRowsByAddress", "installation_id", "repo_owner",
            "repo_name", "pr_number");
    private static final String UPDATE = SQL.statement("UpdateGitHubPRSnapshot");
    private static final String DELETE = SQL.statement("DeleteGitHubPRCheckRuns", "pr_id");
    private static final String INSERT = SQL.statement("InsertGitHubPRCheckRun",
            "pr_id", "head_sha", "ordinal", "name", "status", "is_status_context");
    private static final String GET = SQL.statement("GetGitHubPullRequestByID", "pr_id");
    private static final String LINKS = SqlcQueries.load("github.sql").statement("ListIssueIDsForPullRequest", "pr_id");

    private final GitHubSnapshotRefresh queue;
    private final GitHubSnapshotClient github;
    private final JdbcClient jdbc;
    private final DatabaseReads databaseReads;
    private final TransactionTemplate transactions;
    private final ApplicationEventPublisher events;

    GitHubSnapshotWorker(GitHubSnapshotRefresh queue, Environment env, JdbcClient jdbc, DatabaseReads databaseReads,
            TransactionTemplate transactions, ApplicationEventPublisher events) {
        this.queue = queue;
        this.github = new GitHubSnapshotClient(env);
        this.jdbc = jdbc;
        this.databaseReads = databaseReads;
        this.transactions = transactions;
        this.events = events;
    }

    @Bean
    ReplicaJob githubSnapshotFetch() {
        return new ReplicaJob("github_snapshot_fetch", Duration.ZERO, Duration.ofMillis(500),
                Duration.ofMinutes(2), this::drain);
    }

    private void drain() throws InterruptedException {
        var work = new ArrayList<Callable<Void>>();
        for (Address next; (next = queue.next(Instant.now())) != null; ) {
            Address address = next;
            work.add(() -> {
                refresh(address);
                return null;
            });
        }
        if (work.isEmpty()) return;
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            pool.invokeAll(work);
        }
    }

    void refresh(Address address) {
        boolean chase = false;
        Duration pause = null;
        try {
            Thread.sleep(ThreadLocalRandom.current().nextInt(250));
            Snapshot snapshot = github.fetch(address);
            record Candidate(UUID id, UUID workspace, boolean open) {}
            var rows = databaseReads.read(Business.GITHUB_PR_REFRESH, db ->
                    db.sql(ROWS).params(address.params()).query((rs, index) -> new Candidate(
                            rs.getObject("id", UUID.class), rs.getObject("workspace_id", UUID.class),
                            Set.of("open", "draft").contains(rs.getString("state")))).list());
            boolean applied = false, openApplied = false, openMismatch = false;
            for (Candidate row : rows) {
                try {
                    if (!apply(row.id(), row.workspace(), snapshot)) {
                        openMismatch |= row.open();
                        continue;
                    }
                    applied = true;
                    openApplied |= row.open();
                } catch (DataAccessException failure) {
                    LOG.warn("GitHub PR snapshot write failed ({})", failure.getClass().getSimpleName());
                }
            }
            chase = (openApplied && !snapshot.decided()) || (!applied && openMismatch);
        } catch (GitHubSnapshotClient.RateLimit limited) {
            pause = limited.pause;
        } catch (InterruptedException cancelled) {
            Thread.currentThread().interrupt();
        } catch (Exception failure) {
            LOG.warn("GitHub PR snapshot refresh failed ({})", failure.getClass().getSimpleName());
        } finally {
            queue.finish(address, chase, pause);
        }
    }

    // Guard every workspace mirror independently. A changed head leaves its previous checks intact.
    boolean apply(UUID id, UUID workspace, Snapshot snapshot) {
        return Boolean.TRUE.equals(transactions.execute(tx -> {
            int count = jdbc.sql(UPDATE).param("pr_id", id).param("head_sha", snapshot.head())
                    .param("api_mergeable", snapshot.mergeable()).param("api_merge_state_status", snapshot.mergeState())
                    .param("checks_rollup_state", snapshot.rollup()).param("fetched_at", Timestamp.from(Instant.now()))
                    .update();
            if (count == 0) return false;
            jdbc.sql(DELETE).param("pr_id", id).update();
            int index = 0;
            for (var check : snapshot.checks()) {
                jdbc.sql(INSERT).param("pr_id", id).param("head_sha", snapshot.head()).param("ordinal", index++)
                        .param("name", check.name()).param("status", check.status()).param("conclusion", check.conclusion())
                        .param("details_url", check.link()).param("is_status_context", check.legacy()).update();
            }
            var links = jdbc.sql(LINKS).param("pr_id", id).query(UUID.class).list();
            var payload = jdbc.sql(GET).param("pr_id", id).query((rs, i) ->
                    GitHubAndVcsService.buildPullRequestBroadcastPayload(id, "github", workspace,
                            rs.getString("repo_owner"), rs.getString("repo_name"), rs.getInt("pr_number"),
                            rs.getString("title"), rs.getString("state"), rs.getString("html_url"), rs.getString("branch"),
                            rs.getString("author_login"), rs.getString("author_avatar_url"), rs.getTimestamp("merged_at"),
                            rs.getTimestamp("closed_at"), rs.getTimestamp("pr_created_at"), rs.getTimestamp("pr_updated_at"),
                            rs.getString("mergeable_state"), rs.getInt("additions"), rs.getInt("deletions"),
                            rs.getInt("changed_files"))).single();
            payload.put("snapshot_available", true);
            WorkspaceEvent.publish(events, new WorkspaceEvent("pull_request:updated", workspace, "system", null,
                    Map.of("pull_request", payload, "linked_issue_ids", links), null));
            return true;
        }));
    }
}
