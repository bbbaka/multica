package ai.multica.server.workspaces;

import ai.multica.server.cloud.SeatCapacityClient;
import ai.multica.server.cloud.SeatCapacityDecision;
import ai.multica.server.cloud.SeatCapacityException;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.workers.ReplicaJob;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/** Completes interrupted seat operations with the same leases and workspace locks used by the Go server. */
@Component
final class SeatCapacityWorker {
    private static final Logger LOG = LoggerFactory.getLogger(SeatCapacityWorker.class);
    private static final SqlcQueries SQL = SqlcQueries.load("seat_capacity.sql");
    static final String EXPIRE_INVITATION = SQL.statement("ExpireInvitationForCapacityRecovery", "invitation_id")
            .replaceFirst(";$", "") + " AND workspace_id=:workspace";
    private static final int BATCH = 100;
    private static final int MAX_ATTEMPTS = 10;
    private final JdbcClient jdbc;
    private final SeatCapacityClient client;
    private final WorkspaceSeatLocks locks;

    private record Intent(UUID workspace, UUID token, UUID lease, String action, UUID member, UUID invitation, int attempts) {
        static Intent read(ResultSet rs, int row) throws SQLException {
            return new Intent(rs.getObject("workspace_id", UUID.class), rs.getObject("operation_token", UUID.class),
                    rs.getObject("lease_token", UUID.class), rs.getString("action"), rs.getObject("member_id", UUID.class),
                    rs.getObject("invitation_id", UUID.class), rs.getInt("attempt_count"));
        }
    }

    SeatCapacityWorker(JdbcClient jdbc, SeatCapacityClient client, WorkspaceSeatLocks locks) {
        this.jdbc = jdbc;
        this.client = client;
        this.locks = locks;
    }

    @Bean
    ReplicaJob seatCapacityReconciliation() {
        return new ReplicaJob("seat-capacity", Duration.ZERO, Duration.ofSeconds(30), Duration.ofMinutes(10), this::reconcile);
    }

    private static OffsetDateTime now() {
        return OffsetDateTime.now(ZoneOffset.UTC);
    }

    void reconcile() {
        if (!client.recoveryAvailable()) return;
        var deferred = new HashMap<UUID, OffsetDateTime>();
        for (int i = 0; i < BATCH && !Thread.currentThread().isInterrupted(); i++) {
            var intent = jdbc.sql(SQL.statement("ClaimNextDueSeatCapacityIntent")).param("lease_until", now().plusMinutes(5))
                    .query(Intent::read).optional().orElse(null);
            if (intent == null) break;
            var until = deferred.get(intent.workspace());
            if (until != null && until.isAfter(now())) {
                defer(intent, until);
                continue;
            }
            if (!process(intent, deferred)) break;
        }
    }

    // The request path and the sweeper compete for the same durable intent. Never call Cloud
    // from stale request arguments after a release, confirm or workspace teardown won the race.
    void settleNow(UUID workspace, UUID token, String action, UUID member) {
        if (!client.recoveryAvailable()) return;
        var intent = jdbc.sql("""
                UPDATE seat_capacity_outbox SET lease_token=gen_random_uuid(), next_attempt_at=now()+interval '5 minutes',
                    updated_at=now()
                WHERE workspace_id=:workspace AND operation_token=:token AND action=:action
                  AND member_id IS NOT DISTINCT FROM :member::uuid AND lease_token IS NULL
                  AND dead_lettered_at IS NULL AND next_attempt_at <= now()
                RETURNING *
                """).param("workspace", workspace).param("token", token).param("action", action)
                .param("member", member, Types.OTHER).query(Intent::read).optional().orElse(null);
        if (intent != null) process(intent, new HashMap<>());
    }

    void settleSoon(UUID workspace, UUID token, String action, UUID member) {
        if (!client.recoveryAvailable() || token == null) return;
        Thread.ofVirtual().name("seat-" + action).start(() -> {
            try {
                settleNow(workspace, token, action, member);
            } catch (RuntimeException error) {
                LOG.warn("Seat operation deferred for {} ({})", workspace, error.getClass().getSimpleName());
            }
        });
    }

    private boolean process(Intent intent, HashMap<UUID, OffsetDateTime> deferred) {
        try {
            locks.locked(intent.workspace(), locked -> {
                var current = owned(locked, "GetClaimedSeatCapacityIntent", intent)
                        .query(Intent::read).optional().orElse(null);
                if (current != null && current.workspace().equals(intent.workspace())) settle(locked, current);
                return null;
            });
        } catch (SeatCapacityException error) {
            if (error.isRateLimited()) {
                var until = now().plus(error.retryAfter().isPositive() ? error.retryAfter() : Duration.ofSeconds(1));
                defer(intent, until);
                if (!SeatCapacityException.RATE_LIMIT_SCOPE_WORKSPACE.equals(error.rateLimitScope())) return false;
                deferred.put(intent.workspace(), until);
            } else {
                fail(intent, "capacity request failed (" + error.upstreamStatusCode() + ")");
            }
        } catch (RuntimeException error) {
            fail(intent, error.getClass().getSimpleName());
        }
        return true;
    }

    private void settle(JdbcClient locked, Intent intent) {
        var ws = intent.workspace();
        var token = intent.token();
        try {
            switch (intent.action()) {
                case "reserve_invitation", "consume_invitation", "claim_share_join" -> {
                    var decision = client.getOperation(ws, token);
                    if (decision.managed() && !recover(locked, intent, decision.operation())) return;
                }
                case "confirm" -> {
                    if (!client.confirm(ws, token, intent.member()).allowed()) {
                        throw new IllegalStateException("Confirmation rejected");
                    }
                }
                case "release" -> checkRelease(client.release(ws, token));
                case "release_member" -> checkRelease(client.releaseMember(ws, intent.member()));
                default -> throw new IllegalStateException("Unknown seat operation");
            }
        } catch (SeatCapacityException failure) {
            if (!failure.isNotFound() || "confirm".equals(intent.action())) throw failure;
        }
        owned(locked, "DeleteClaimedSeatCapacityIntent", intent).update();
    }

    private static void checkRelease(SeatCapacityDecision decision) {
        if (decision.managed() && !decision.allowed() && !"released".equals(decision.reason())) {
            throw new IllegalStateException("Release rejected");
        }
    }

    /** Return true to delete this intent, false after a guarded transition to another action. */
    private boolean recover(JdbcClient locked, Intent intent, SeatCapacityDecision.Operation operation) {
        if (operation == null || operation.state() == null
                || operation.workspaceId() != null && !operation.workspaceId().equals(intent.workspace())
                || operation.token() != null && !operation.token().equals(intent.token())) {
            throw new IllegalStateException("Invalid capacity operation");
        }
        if ("reserve_invitation".equals(intent.action())) {
            if ("released".equals(operation.state())) return true;
            if (!"reserved".equals(operation.state())) throw new IllegalStateException("Unexpected reservation state");
            if (intent.invitation() != null && locked.sql("""
                    SELECT EXISTS (SELECT 1 FROM workspace_invitation WHERE id=? AND workspace_id=? AND status='pending')
                    """).params(intent.invitation(), intent.workspace()).query(Boolean.class).single()) return true;
            releaseInstead(locked, intent);
            return false;
        }
        return switch (operation.state()) {
            case "reserved", "used" -> true;
            case "released" -> {
                expire(locked, intent);
                yield true;
            }
            case "consuming" -> {
                if (releaseInstead(locked, intent)) expire(locked, intent);
                yield false;
            }
            default -> throw new IllegalStateException("Unexpected consumption state");
        };
    }

    private boolean releaseInstead(JdbcClient locked, Intent intent) {
        return locked.sql(SQL.statement("TransitionClaimedSeatCapacityIntent"))
                .param("next_action", "release").param("current_action", intent.action())
                .param("member_id", null, Types.OTHER).param("next_attempt_at", now())
                .param("operation_token", intent.token()).param("lease_token", intent.lease()).update() == 1;
    }

    private void expire(JdbcClient locked, Intent intent) {
        if ("consume_invitation".equals(intent.action()) && intent.invitation() != null) {
            locked.sql(EXPIRE_INVITATION).param("invitation_id", intent.invitation())
                    .param("workspace", intent.workspace()).update();
        }
    }

    private void defer(Intent intent, OffsetDateTime until) {
        owned(jdbc, "DeferClaimedSeatCapacityIntent", intent).param("last_error", "capacity request rate limited")
                .param("next_attempt_at", until).update();
    }

    private void fail(Intent intent, String reason) {
        if (intent.attempts() + 1 >= MAX_ATTEMPTS) {
            if (owned(jdbc, "MarkClaimedSeatCapacityIntentDeadLettered", intent).param("last_error", reason).update() == 1) {
                LOG.error("Seat operation {} exhausted retries for workspace {}", intent.action(), intent.workspace());
            }
            return;
        }
        long delay = Math.min(300, 5L << Math.clamp(intent.attempts(), 0, 6));
        owned(jdbc, "MarkClaimedSeatCapacityIntentFailed", intent).param("last_error", reason)
                .param("next_attempt_at", now().plusSeconds(delay)).update();
    }

    private static JdbcClient.StatementSpec owned(JdbcClient db, String name, Intent intent) {
        return db.sql(SQL.statement(name)).param("operation_token", intent.token()).param("action", intent.action())
                .param("lease_token", intent.lease());
    }
}
