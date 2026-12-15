package ai.multica.server.workspaces;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import ai.multica.server.IsolatedTestSchema;
import ai.multica.server.cloud.SeatCapacityClient;
import ai.multica.server.cloud.SeatCapacityException;
import ai.multica.server.workspaces.WorkspaceModels.HttpFailure;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import com.zaxxer.hikari.HikariDataSource;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.jdbc.JdbcConnectionDetails;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "JWT_SECRET=capacity-worker-test"})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
class SeatCapacityDatabaseTest {
    @Autowired JdbcConnectionDetails database;
    private final UUID workspace = UUID.randomUUID();
    private final UUID member = UUID.randomUUID();
    private final UUID user = UUID.randomUUID();
    private final ConcurrentLinkedQueue<Reply> replies = new ConcurrentLinkedQueue<>();
    private final List<String> calls = new CopyOnWriteArrayList<>();
    private IsolatedTestSchema schema;
    private JdbcTemplate db;
    private HttpServer cloud;
    private SeatCapacityClient client;
    private SeatCapacityWorker worker;
    private WorkspaceSeatLocks locks;
    private WorkspaceEntitlementService service;

    private record Reply(int status, String body, String scope) {}
    private static final String ALLOWED = "{\"managed\":true,\"allowed\":true}";
    private static final String UNMANAGED = "{\"managed\":false,\"allowed\":true}";
    private static final String REFUSED = "{\"managed\":true,\"allowed\":false,\"reason\":\"capacity_full\"}";

    @BeforeEach
    void prepare() throws IOException {
        schema = new IsolatedTestSchema(database, "seat_capacity_outbox", "workspace_invitation");
        db = schema.db;
        cloud = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        cloud.createContext("/api/v1/internal/subscriptions/", exchange -> {
            try (exchange) {
                exchange.getRequestBody().readAllBytes();
                calls.add(exchange.getRequestURI().getPath().split("/capacity/", 2)[1]);
                var reply = replies.poll();
                if (reply == null) reply = new Reply(500, "unexpected", "");
                if (reply.status() == 429) {
                    exchange.getResponseHeaders().set("Retry-After", "120");
                    exchange.getResponseHeaders().set(SeatCapacityClient.RATE_LIMIT_SCOPE_HEADER, reply.scope());
                }
                byte[] body = reply.body().getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(reply.status(), body.length);
                exchange.getResponseBody().write(body);
            }
        });
        cloud.start();
        client = new SeatCapacityClient("http://127.0.0.1:" + cloud.getAddress().getPort(), "fixture");
        locks = new WorkspaceSeatLocks(db.getDataSource());
        worker = new SeatCapacityWorker(schema.client, client, locks);
        service = new WorkspaceEntitlementService(schema.client, schema.transactions.getTransactionManager(), null,
                client, locks, worker, null, null, new ObjectMapper());
    }

    @AfterEach
    void cleanUp() {
        if (cloud != null) cloud.stop(0);
        if (schema != null) schema.close();
    }

    private void respond(String body) {
        replies.add(new Reply(200, body, ""));
    }

    private void state(String value) {
        respond("{\"managed\":true,\"allowed\":true,\"operation\":{\"state\":\"" + value + "\"}}");
    }

    private UUID invitation() {
        return db.queryForObject("""
                INSERT INTO workspace_invitation(workspace_id,inviter_id,invitee_email,role)
                VALUES (?,gen_random_uuid(),?,'member') RETURNING id
                """, UUID.class, workspace, UUID.randomUUID() + "@example.test");
    }

    private UUID enqueue(UUID ws, String action, int age) {
        UUID token = UUID.randomUUID();
        db.update("""
                INSERT INTO seat_capacity_outbox(workspace_id,operation_token,action,member_id,next_attempt_at)
                VALUES (?,?,?,?,now()-make_interval(mins => ?))
                """, ws, token, action, "release".equals(action) ? null : member, age);
        return token;
    }

    private void due() {
        db.update("UPDATE seat_capacity_outbox SET next_attempt_at=now()-interval '1 minute'");
    }

    private int pending() {
        return db.queryForObject("SELECT count(*) FROM seat_capacity_outbox", Integer.class);
    }

    @Test
    void managedAdmissionCommitsBeforeConfirmationAndLateCompensationCannotReverseIt() {
        var token = invitation();
        respond(ALLOWED);
        respond(ALLOWED);
        respond(ALLOWED);
        service.reserveInvitationCapacity(workspace, token, Instant.now().plusSeconds(3600));
        assertThat(service.beginInvitationConsume(workspace, token, user, null)).isTrue();
        assertThat(db.queryForObject("""
                SELECT action='consume_invitation' AND delivered_at IS NOT NULL AND next_attempt_at>now()+interval '4 minutes'
                FROM seat_capacity_outbox
                """, Boolean.class)).isTrue();
        schema.transactions.executeWithoutResult(tx -> {
            service.transitionSeatIntentToConfirmInTx(token, "consume_invitation", member);
            tx.setRollbackOnly();
        });
        assertThat(db.queryForObject("SELECT action FROM seat_capacity_outbox", String.class)).isEqualTo("consume_invitation");
        service.transitionSeatIntentToConfirmInTx(token, "consume_invitation", member);
        service.releaseSeatBestEffort(workspace, token);
        worker.settleNow(workspace, token, "confirm", UUID.randomUUID());
        assertThat(pending()).isOne();
        service.confirmSeatBestEffort(workspace, token, member);
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(pending()).isZero());
        assertThat(calls).containsExactly("reserve", "consume", "confirm");
    }

    @Test
    void refusedConsumeExpiresInvitationAndUnmanagedResponsesLeaveNoWork() {
        var token = invitation();
        respond(REFUSED);
        assertThatThrownBy(() -> service.beginInvitationConsume(workspace, token, user, null)).isInstanceOf(HttpFailure.class);
        assertThat(db.queryForObject("SELECT status FROM workspace_invitation", String.class)).isEqualTo("expired");
        assertThat(pending()).isZero();
        respond(UNMANAGED);
        respond(UNMANAGED);
        respond(UNMANAGED);
        UUID second = invitation();
        service.reserveInvitationCapacity(workspace, second, Instant.now().plusSeconds(3600));
        assertThat(service.beginInvitationConsume(workspace, second, user, null)).isFalse();
        assertThat(service.beginShareJoinCapacity(workspace, UUID.randomUUID(), user)).isNull();
        assertThat(pending()).isZero();
        assertThatThrownBy(() -> service.transitionSeatIntentToConfirmInTx(second, "consume_invitation", member))
                .isInstanceOf(HttpFailure.class);
    }

    @Test
    void interruptionAfterConsumptionExpiresThePendingInvitationAndReleasesTheSeat() {
        var token = invitation();
        replies.add(new Reply(503, "temporary", ""));
        assertThatThrownBy(() -> service.beginInvitationConsume(workspace, token, user, null)).isInstanceOf(HttpFailure.class);
        assertThat(pending()).isOne();
        assertThat(db.queryForObject("SELECT delivered_at IS NULL FROM seat_capacity_outbox", Boolean.class)).isTrue();
        due();
        state("consuming");
        respond(ALLOWED);
        worker.reconcile();
        assertThat(calls).containsExactly("consume", "operations/" + token, "release");
        assertThat(db.queryForObject("SELECT status FROM workspace_invitation", String.class)).isEqualTo("expired");
        assertThat(pending()).isZero();
    }

    @Test
    void recoveredReservationRemainsForPendingInvitationAndIsReleasedForAMissingOne() {
        UUID valid = invitation();
        respond(ALLOWED);
        service.reserveInvitationCapacity(workspace, valid, Instant.now().plusSeconds(3600));
        due();
        state("reserved");
        worker.reconcile();
        assertThat(pending()).isZero();
        assertThat(db.queryForObject("SELECT status FROM workspace_invitation", String.class)).isEqualTo("pending");
        UUID absent = UUID.randomUUID();
        respond(ALLOWED);
        service.reserveInvitationCapacity(workspace, absent, Instant.now().plusSeconds(3600));
        due();
        state("reserved");
        replies.add(new Reply(404, "{}", ""));
        worker.reconcile();
        assertThat(pending()).isZero();
        assertThat(calls).containsExactly("reserve", "operations/" + valid, "reserve", "operations/" + absent, "release");
    }

    @Test
    void rejectedAndUncertainReservationsHaveDifferentCompensationPaths() {
        var token = invitation();
        replies.add(new Reply(429, "{}", "workspace"));
        assertThatThrownBy(() -> service.reserveInvitationCapacity(workspace, token, Instant.now().plusSeconds(3600)))
                .isInstanceOf(HttpFailure.class);
        assertThat(pending()).isZero();
        replies.add(new Reply(503, "temporary", ""));
        respond(ALLOWED);
        assertThatThrownBy(() -> service.reserveInvitationCapacity(workspace, token, Instant.now().plusSeconds(3600)))
                .isInstanceOf(HttpFailure.class);
        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(pending()).isZero());
        assertThat(calls).containsExactly("reserve", "reserve", "release");
    }

    @Test
    void unknownOperationAndMissingConfirmRetryWithoutTouchingAnotherWorkspace() {
        UUID id = invitation();
        UUID other = UUID.randomUUID();
        db.update("""
                INSERT INTO seat_capacity_outbox(workspace_id,operation_token,action,invitation_id,user_id,next_attempt_at)
                VALUES (?,?, 'consume_invitation',?,?,now()-interval '3 minutes')
                """, other, id, id, user);
        UUID token = enqueue(other, "confirm", 2);
        enqueue(other, "release", 1);
        state("released");
        replies.add(new Reply(404, "{}", ""));
        respond("{\"managed\":true,\"allowed\":false,\"reason\":\"released\"}");
        worker.reconcile();
        assertThat(db.queryForObject("SELECT status FROM workspace_invitation", String.class)).isEqualTo("pending");
        assertThat(db.queryForList("SELECT operation_token FROM seat_capacity_outbox", UUID.class)).containsExactly(token);
        assertThat(db.queryForObject("""
                SELECT attempt_count=1 AND lease_token IS NULL AND dead_lettered_at IS NULL
                    AND next_attempt_at>now() AND next_attempt_at<=now()+interval '6 seconds' FROM seat_capacity_outbox
                """, Boolean.class)).isTrue();
    }

    @Test
    void anInterruptedShareJoinCanBeReactivatedAndClaimedOnlyOnce() throws Exception {
        UUID link = UUID.randomUUID();
        respond(ALLOWED);
        var token = service.beginShareJoinCapacity(workspace, link, user);
        // A failed compensating release retains the link and user so a new claim reuses the token.
        due();
        state("consuming");
        replies.add(new Reply(503, "temporary", ""));
        worker.reconcile();
        assertThat(db.queryForObject("SELECT action FROM seat_capacity_outbox", String.class)).isEqualTo("release");
        respond(ALLOWED);
        assertThat(service.beginShareJoinCapacity(workspace, link, user)).isEqualTo(token);
        service.transitionSeatIntentToConfirmInTx(token, "claim_share_join", member);
        assertThatThrownBy(() -> service.beginShareJoinCapacity(workspace, link, user)).isInstanceOf(HttpFailure.class);
        respond(ALLOWED);
        var peer = new SeatCapacityWorker(schema.client, client, new WorkspaceSeatLocks(db.getDataSource()));
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var a = pool.submit(worker::reconcile);
            var b = pool.submit(peer::reconcile);
            a.get();
            b.get();
        }
        assertThat(calls).containsExactly("claim", "operations/" + token, "release", "claim", "confirm");
        assertThat(pending()).isZero();
    }

    @Test
    void workspaceRateLimitDefersOnlyItsOwnRowsWithoutSpendingRetryBudget() {
        enqueue(workspace, "release", 3);
        enqueue(workspace, "release_member", 2);
        enqueue(UUID.randomUUID(), "confirm", 1);
        replies.add(new Reply(429, "{}", "workspace"));
        respond(ALLOWED);
        worker.reconcile();
        assertThat(calls).containsExactly("release", "confirm");
        assertThat(db.queryForObject("""
                SELECT count(*)=2 AND count(DISTINCT next_attempt_at)=1 AND bool_and(attempt_count=0 AND lease_token IS NULL
                    AND next_attempt_at>now()+interval '1 minute') FROM seat_capacity_outbox
                """, Boolean.class)).isTrue();
    }

    @Test
    void globalRateLimitStopsTheBatchAndTenthFailureIsDeadLettered() {
        var token = enqueue(workspace, "release_member", 2);
        enqueue(UUID.randomUUID(), "confirm", 1);
        replies.add(new Reply(429, "{}", "global"));
        worker.reconcile();
        assertThat(calls).containsExactly("release-member");
        assertThat(db.queryForObject("SELECT count(*) FROM seat_capacity_outbox WHERE next_attempt_at<=now()", Integer.class))
                .isOne();
        db.update("UPDATE seat_capacity_outbox SET attempt_count=9 WHERE action='confirm'");
        respond(REFUSED);
        worker.reconcile();
        assertThat(db.queryForObject("""
                SELECT dead_lettered_at IS NOT NULL AND lease_token IS NULL AND attempt_count=10
                FROM seat_capacity_outbox WHERE action='confirm'
                """, Boolean.class)).isTrue();
        due();
        replies.add(new Reply(404, "{}", ""));
        worker.reconcile();
        assertThat(db.queryForObject("SELECT count(*) FROM seat_capacity_outbox WHERE operation_token=?", Integer.class, token)).isZero();
        assertThat(calls).containsExactly("release-member", "confirm", "release-member");
    }

    @Test
    void aStaleClaimMustBeReadAgainAfterWaitingForTheWorkspaceLock() throws Exception {
        UUID token = enqueue(workspace, "release", 1);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var pendingWorker = schema.transactions.execute(tx -> {
                db.queryForObject("SELECT pg_advisory_xact_lock(?)", Object.class, WorkspaceSeatLocks.key(workspace));
                var attempt = pool.submit(worker::reconcile);
                await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                        assertThat(db.queryForObject("SELECT lease_token FROM seat_capacity_outbox", UUID.class)).isNotNull());
                db.update("""
                        UPDATE seat_capacity_outbox SET action='confirm',member_id=?,lease_token=NULL,
                            next_attempt_at=now()+interval '5 minutes' WHERE operation_token=?
                        """, member, token);
                return attempt;
            });
            pendingWorker.get();
        }
        assertThat(calls).isEmpty();
        assertThat(db.queryForObject("SELECT action FROM seat_capacity_outbox", String.class)).isEqualTo("confirm");
    }

    @Test
    void localWaitersNeverPinTheConnectionPoolAndAnExpiredDeadlineStopsPolling() throws Exception {
        assertThat(WorkspaceSeatLocks.key(UUID.fromString("00112233-4455-6677-8899-aabbccddeeff"))).isEqualTo(3296570344955583322L);
        try (var data = new HikariDataSource(); var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            data.setJdbcUrl(database.getJdbcUrl());
            data.setUsername(database.getUsername());
            data.setPassword(database.getPassword());
            data.setMaximumPoolSize(4);
            data.setMinimumIdle(0);
            var shared = new WorkspaceSeatLocks(data);
            var acquired = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var holder = pool.submit(() -> shared.locked(workspace, ignored -> {
                acquired.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    throw new AssertionError(e);
                }
                return true;
            }));
            try {
                assertThat(acquired.await(20, TimeUnit.SECONDS)).isTrue();
                var waiting = new ArrayList<Future<?>>();
                for (int i = 0; i < 12; i++) {
                    waiting.add(pool.submit(() -> assertThatThrownBy(() ->
                            shared.locked(workspace, Duration.ofMillis(100), ignored -> false))
                            .isInstanceOf(SeatCapacityException.class)));
                }
                assertThatThrownBy(() -> locks.locked(workspace, Duration.ofMillis(100), ignored -> false))
                        .isInstanceOf(SeatCapacityException.class);
                for (var f : waiting) f.get();
                assertThat(data.getHikariPoolMXBean().getActiveConnections()).isOne();
                try (var other = data.getConnection()) {
                    assertThat(other.isValid(3)).isTrue();
                }
            } finally {
                release.countDown();
            }
            assertThat(holder.get()).isTrue();
            assertThat(locks.locked(workspace, ignored -> true).booleanValue()).isTrue();
        }
    }
}
