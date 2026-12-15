# Java server handoff

## Goal
Move the complete HTTP server, realtime protocols and background workers to Java 21 and Spring Boot 3.3.
Keep the CLI, daemon executable, migration runner and standalone tools in Go.

## Decisions
Use Maven in `server/java` and the existing PostgreSQL schema. Keep the Go router and workers as the default.
Keep the draft PR in the fork. Do not submit a PR to the upstream project.
Compare each group with Go before routing traffic. Send each mutation to one writer. Keep optional extension code in `server/ee`.

## State
Branch `feature/java21-server` contains the incremental port. See [the module guide](README.md) for routes, settings and rollback.
Go entry points are [the router](../cmd/server/router.go) and [the signed adapter](../internal/handler/java_backend.go).
Java starts in [ServerApplication](src/main/java/ai/multica/server/ServerApplication.java).
The route check accounts for 708 Go method and path pairs, including six optional project-folder endpoints.
Plugins, the MCP gateway and connected apps are in the comparison builds. Exercise both disabled and enabled flags.
Tomcat blocks TRACE and CONNECT before MVC. Keep these eight method and path pairs separate from public protocol checks.
Channel adapters, leased replies, Slack history, private events, daemon acknowledgments and cross-node control are implemented.
An isolated snapshot passed 1008 standard and 1012 extension tests with PostgreSQL and Redis. Re-run after changes.
Only 23 reads and two preference writes support signed Go delegation. Native Java endpoints are exercised directly.
[Workers](src/main/java/ai/multica/server/workers) share PostgreSQL leases with Go. Leave MULTICA_JAVA_WORKERS unset during comparison.
The Go maintenance client passed pause, resume and verification. The realtime client passed twice with three JVMs.
Inbox trimming and two-pass workspace cleanup passed isolated database tests. Multi-process worker acceptance remains open.

## Next steps
Complete seat recovery, batched heartbeats, remaining channel and relay work and opt-in primary startup.
Exercise the separate maintenance, metrics and collaboration listeners, scheduled jobs and shutdown under load.
Run both Maven profiles with PostgreSQL and Redis, Go race tests, the packaged Java server and the script regression suite.
Reconcile mapping inventory with real HTTP, WebSocket, provider and scheduler coverage before selecting a production writer.
