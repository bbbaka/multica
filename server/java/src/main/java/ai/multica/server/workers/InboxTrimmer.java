package ai.multica.server.workers;

import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import java.sql.Types;
import java.time.Duration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.annotation.Bean;
import org.springframework.context.event.EventListener;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Component;

/** Uses the same visibility, snooze ranking and SKIP LOCKED queries as the inbox reader and Go worker. */
@Component
@ConditionalOnProperty(name = "MULTICA_JAVA_WORKERS", havingValue = "true")
public final class InboxTrimmer {
    private static final Logger LOG = LoggerFactory.getLogger(InboxTrimmer.class);
    public static final int ACTIVE_LIMIT = 2000;
    private static final int BATCH = 500;
    private static final int MAX_BATCHES = 20;
    private static final SqlcQueries INBOX = SqlcQueries.load("inbox.sql");
    private static final String HIDDEN = SqlcQueries.load("project_member.sql").statement("ListHiddenProjectIDsForUser");
    private static final String OVERFLOWS = INBOX.statement("InboxOverflows", "workspace_id", "recipient_type", "recipient_id");
    private static final String SETTLED = INBOX.statement("InboxReturnsSettled", "workspace_id", "recipient_type", "recipient_id");
    private static final String NORMALIZE = INBOX.statement("NormalizeInboxReturns");
    private static final String ARCHIVE = INBOX.statement("ArchiveInboxOverflow");
    private static final String BACKFILL = INBOX.statement("BackfillInboxSnoozeReturns");

    private record Recipient(UUID workspace, String type, UUID id) {}
    private final JdbcClient jdbc;
    private final ApplicationEventPublisher events;
    private Set<Recipient> pending = new LinkedHashSet<>();

    InboxTrimmer(JdbcClient jdbc, ApplicationEventPublisher events) {
        this.jdbc = jdbc;
        this.events = events;
    }

    @EventListener
    void mark(WorkspaceEvent event) {
        if (event.workspaceId() == null || event.payload() == null) return;
        UUID recipient;
        String type;
        switch (event.type()) {
            case "inbox:new" -> {
                if (!(event.payload().get("item") instanceof Map<?, ?> item)) return;
                UUID workspace = ReadContext.parseId(Objects.toString(item.get("workspace_id"), ""));
                if (!event.workspaceId().equals(workspace)) return;
                recipient = ReadContext.parseId(Objects.toString(item.get("recipient_id"), ""));
                type = Objects.toString(item.get("recipient_type"), "");
                if (!"member".equals(type) && !"agent".equals(type)) return;
            }
            case "inbox:unarchived", "inbox:unsnoozed" -> {
                recipient = ReadContext.parseId(Objects.toString(event.payload().get("recipient_id"), ""));
                type = "member";
            }
            default -> { return; }
        }
        if (recipient == null || event.memberPrivateUserId() != null && !event.memberPrivateUserId().equals(recipient)) return;
        enqueue(new Recipient(event.workspaceId(), type, recipient));
    }

    public void markFullInbox(UUID workspace, UUID member) {
        enqueue(new Recipient(workspace, "member", member));
    }

    private synchronized void enqueue(Recipient recipient) {
        pending.add(recipient);
    }

    private synchronized Set<Recipient> drain() {
        var batch = pending;
        pending = new LinkedHashSet<>();
        return batch;
    }

    @Bean
    ReplicaJob inboxTrimJob() {
        return new ReplicaJob("inbox-trim", Duration.ofSeconds(30), Duration.ofSeconds(30), Duration.ofSeconds(25),
                this::flush);
    }

    @Bean
    ReplicaJob inboxSnoozeBackfill() {
        return new ReplicaJob("inbox-snooze-returns", Duration.ZERO, Duration.ofMinutes(15), Duration.ofMinutes(2),
                2, this::backfill);
    }

    void backfill() {
        while (!Thread.currentThread().isInterrupted()) {
            int updated = jdbc.sql(BACKFILL).param("workspace_id", null, Types.OTHER).param("batch_size", BATCH).update();
            if (updated < BATCH) return;
        }
    }

    void flush() {
        for (Recipient r : drain()) {
            if (Thread.currentThread().isInterrupted()) {
                enqueue(r);
                continue;
            }
            try {
                trim(r);
            } catch (RuntimeException failure) {
                enqueue(r);
                LOG.warn("Inbox trim deferred for workspace {} ({})", r.workspace(), failure.getClass().getSimpleName());
            }
        }
    }

    private void trim(Recipient r) {
        List<UUID> hidden = "member".equals(r.type())
                ? jdbc.sql(HIDDEN).param("workspace_id", r.workspace()).param("user_id", r.id()).query(UUID.class).list()
                : List.of();
        if (!overflows(r, hidden)) return;
        for (int i = 0; i < MAX_BATCHES && !Thread.currentThread().isInterrupted(); i++) {
            if (recipient(NORMALIZE, r).param("batch_size", BATCH).update() < BATCH) break;
        }
        if (Thread.currentThread().isInterrupted() || !recipient(SETTLED, r).query(Boolean.class).single()) {
            enqueue(r);
            return;
        }
        int archived = 0;
        try {
            for (int i = 0; i < MAX_BATCHES && !Thread.currentThread().isInterrupted(); i++) {
                int count = visible(ARCHIVE, r, hidden).param("batch_size", BATCH).update();
                archived += count;
                if (count < BATCH) break;
            }
            if (Thread.currentThread().isInterrupted() || overflows(r, hidden)) enqueue(r);
        } finally {
            if (archived > 0 && "member".equals(r.type())) {
                events.publishEvent(new WorkspaceEvent("inbox:batch-archived", r.workspace(), "system", null,
                        Map.of("recipient_id", r.id().toString(), "count", archived, "reason", "inbox_limit"), r.id()));
            }
        }
    }

    private boolean overflows(Recipient r, List<UUID> hidden) {
        return visible(OVERFLOWS, r, hidden).query(Boolean.class).single();
    }

    private JdbcClient.StatementSpec recipient(String sql, Recipient r) {
        return jdbc.sql(sql).param("workspace_id", r.workspace()).param("recipient_type", r.type()).param("recipient_id", r.id());
    }

    private JdbcClient.StatementSpec visible(String sql, Recipient r, List<UUID> hidden) {
        return recipient(sql, r).param("hidden_project_ids", new SqlArrayValue("uuid", hidden.toArray())).param("keep", ACTIVE_LIMIT);
    }
}
