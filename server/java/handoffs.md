# Java server handoff

## Goal
Move the complete HTTP server, realtime protocols and background workers to Java 21 and Spring Boot 3.3.
Keep the CLI, daemon executable, migration runner and standalone tools in Go.

## Decisions
Use Maven in `server/java` and the existing PostgreSQL schema. Keep the Go router and workers as the default.
Keep the draft PR in the fork. Do not submit a PR to the upstream project.
Compare each group with Go before routing traffic. Send each mutation to one writer. Keep optional extension code in `server/ee`.

## State
Branch `feature/java21-server` includes `make api-java-dev`. See [the module guide](README.md) for settings and rollback.
Compare [the Go router](../cmd/server/router.go) with [ServerApplication](src/main/java/ai/multica/server/ServerApplication.java).
The route check accounts for 708 Go method and path pairs, including six optional project-folder endpoints.
Tomcat blocks TRACE and CONNECT before MVC. Keep these eight method and path pairs separate from public protocol checks.
The [signed adapter](../internal/handler/java_backend.go) delegates 23 reads and two preference writes. Test other requests directly.
[Membership tests](../cmd/server/java_membership_test.go) replay accepted invitations across servers in both directions.
Replica reads use primary authorization. Paused replication, writer fallback, circuit recovery and key rotation were exercised.
The primary role enables [workers](src/main/java/ai/multica/server/workers), event consumers and cross-node realtime.
Two Java processes took turns running ten job types without duplicate execution. Seat recovery and heartbeat tests passed.
[Managed execution](src/main/java/ai/multica/server/daemon/QoderSupervisor.java) uses PostgreSQL leadership and encrypted journals.
The Go maintenance client passed pause, resume and verification. Metrics and collaboration callbacks use separate ports.
Self-hosted reporting honors DO_NOT_TRACK. Business counters use bounded labels and discard rolled-back writes.
[Live comparisons](verify-live.py) passed both switch configurations and sharded, dual and legacy client tests on three JVMs.

## Next steps
Compare remaining daemon payloads, process services and deployment defaults with the Go implementation.
Run both Maven profiles with PostgreSQL and Redis. Export the extension inventory before live comparisons and Go race tests.
Reconcile mapping inventory with HTTP, WebSocket, provider and scheduler behavior before selecting a production writer.
