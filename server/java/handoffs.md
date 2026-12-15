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
Go entry points are [the router](../cmd/server/router.go) and [the signed adapter](../internal/handler/java_backend.go).
Java starts in [ServerApplication](src/main/java/ai/multica/server/ServerApplication.java).
The route check accounts for 708 Go method and path pairs, including six optional project-folder endpoints.
Tomcat blocks TRACE and CONNECT before MVC. Keep these eight method and path pairs separate from public protocol checks.
The standard and extension test suites use PostgreSQL and Redis. Export the extension route inventory for Go tests.
Only 23 reads and two preference writes support signed Go delegation. Native Java endpoints are exercised directly.
The primary role enables [workers](src/main/java/ai/multica/server/workers), event consumers and cross-node realtime.
Two Java processes took turns running ten job types without duplicate execution. Seat recovery and heartbeat tests passed.
[Managed execution](src/main/java/ai/multica/server/daemon/QoderSupervisor.java) uses PostgreSQL leadership and encrypted journals.
Tests cover owner revocation, handover, interrupted submission, issue review and chat delivery with a loopback provider.
The Go maintenance client passed pause, resume and verification. Metrics and collaboration callbacks use separate ports.
[Live comparisons](verify-live.py) passed both switch configurations and sharded, dual and legacy client tests on three JVMs.

## Next steps
Compare remaining daemon payloads, process services and deployment defaults with the Go implementation.
Run both Maven profiles, the live comparison, Go race tests and script checks after changes.
Reconcile mapping inventory with HTTP, WebSocket, provider and scheduler behavior before selecting a production writer.
