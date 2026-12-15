# Java server handoff

## Goal
Port the HTTP backend, WebSockets and background workers to Java 21 and Spring Boot 3.3.13.
Keep the CLI, daemon executable, migration runner and standalone tools in Go.

## Decisions
Use Maven, the existing PostgreSQL schema and the Go migration runner. Keep the optional extension in `server/ee`.
Keep Go as the default, use one writer at a time and compare behavior before switching traffic.
Keep the draft PR in the fork. Do not submit a PR to the upstream project.

## State
All 708 method and path registrations in the route inventory are covered by the Java server (`640` native, `25` delegated opt-in, `14` local/public, `11` OPTIONS, `8` servlet container TRACE/CONNECT rejections, `6` optional `ee` project-folder routes, `4` servlet filters, `0` remaining Go-only routes).
Workflow handoff previews, create/update/batch validation, deferred squad runs, pull request summary envelopes, auto-complete re-enable semantics, automatic-to-manual PR link conversion, direct squad handoffs (leader dispatch, member-to-member round and daily guards with `handed_to_leader` redirect, human mentions, and refused-mention fallback), `issue.first_executed_at` stamping with `multica_issue_executed_total`, runtime registration/readiness/failure/offline and webhook delivery/rate-limit Prometheus counters, and build/HTTP server defaults (`COMMIT`/`VERSION`, keep-alive, graceful drain) are aligned with Go.
Full verification passed: Maven standard (`1,201` tests, 0 skipped), Maven `-Pee` (`1,205` tests, 0 skipped), `python3 server/java/verify-live.py` (`488` and `489` HTTP parity checks across feature-flag combinations, Go daemon WebSocket client, and `10` three-JVM realtime/collaboration checks), `pnpm test:scripts`, and `make test` across all `99` Go packages with `-race`.

## Next steps
1. Keep Go as the default writer until an explicit operator cutover enables `MULTICA_JAVA_PRIMARY=true` on an isolated or target deployment.
2. Re-run `mvn -B -ntp -f server/java/pom.xml clean verify`, `mvn -B -ntp -f server/java/pom.xml -Pee clean verify`, and `python3 server/java/verify-live.py` whenever upstream Go handlers or SQL queries change.
