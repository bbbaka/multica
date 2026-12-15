# Multica Java backend

This is an incremental port of the HTTP server to Java 21 and Spring Boot 3.3.13.
The default server, its background jobs, the CLI, the daemon and the migration command still run in Go.
For side-by-side comparisons, run Java on the same host, from the same checkout and with the same database, time zone and public configuration.
Use the same PostgreSQL session time zone for both processes. Daily agent activity follows the database session's day boundary.
Keep its port private. The public configuration advertises capabilities of the combined deployment.

## Running the Java server

Run `make java-server` with JDK 21 and Maven to package the standard jar.
For a standalone development instance, apply the Go migrations to a disposable database first.
Choose an environment file with its own database, Redis, secrets, mail and provider settings, then run
`make ENV_FILE=.env.java api-java-dev` from the repository root. The target uses the same environment
file selection and API port as `make api-dev` and passes the Git commit to `/health`. Check
`/readyz` for database and schema readiness. In the absence of a custom file, Make uses the regular
development configuration. Check the selected database before starting the process.

`api-java-dev` sets `MULTICA_JAVA_PRIMARY=true`. It enables scheduled work, event consumers and the
full realtime hub. Some jobs operate across all workspaces and send messages to configured providers.
Stop the Go backend first if the two processes would share these resources. Running the jar directly
leaves this role off by default. Direct HTTP writes still mutate the configured database in either mode.

## Build and test

Use JDK 21, Maven, the Go version selected by `server/go.mod`, a disposable PostgreSQL database and an isolated Redis database.
Run these commands from the repository root with `DATABASE_URL` set to the test database.
Create a second disposable database named `multica_runtime_workers_test` and point `MULTICA_TEST_RUNTIME_DATABASE_URL`
to it. Runtime recovery and garbage collection scan all workspaces in this database.
The Java process reads the migration versions packaged from `server/migrations`. Only the existing Go command applies migrations.

```sh
(cd server && go run ./cmd/migrate up)
(cd server && DATABASE_URL="${MULTICA_TEST_RUNTIME_DATABASE_URL:?}" go run ./cmd/migrate up)
export MULTICA_TEST_DATABASE_URL="$DATABASE_URL"
export MULTICA_TEST_REDIS_URL=redis://127.0.0.1:6379/2
mvn -B -ntp -f server/java/pom.xml clean verify
```

For project folders, build the separate extension and export its route inventory.

```sh
export MULTICA_TEST_JAVA_ROUTES="$PWD/server/bin/java-routes.txt"
mvn -B -ntp -f server/java/pom.xml -Pee clean verify
```
The extension jar is `server/bin/java-ee/multica-server.jar` and includes the [extension license](../ee/LICENSE).
The default build in `server/bin/java` excludes this code and its queries.

Without the database and Redis variables, Maven skips the corresponding integration suites.
Database tests use rollback transactions or committed, isolated fixtures with explicit cleanup for multi-connection tests.
Redis tests remove their own keys. SMTP, Resend and OAuth tests use local fixtures.
After building both profiles, run the live comparison from the repository root with Python 3.9 or later.
Keep `MULTICA_TEST_DATABASE_URL` and `MULTICA_TEST_JAVA_ROUTES` from the builds above. Select two
additional disposable loopback Redis databases. The comparison creates fixtures and leaves bounded streams.
Use disposable data only.

```sh
export MULTICA_TEST_JAVA_RELAY_REDIS_URL=redis://127.0.0.1:6379/3
export MULTICA_TEST_REALTIME_REDIS_URL=redis://127.0.0.1:6379/4
python3 server/java/verify-live.py
```

The runner starts the standard jar on loopback with generated credentials and calls it with Go clients
under the race detector. It exercises both feature configurations, the daemon control transport, and
sharded, dual and legacy realtime relays across three JVMs. Local HTTP servers handle mail, app provider,
chat model and collaboration traffic. Worker and event processing stay off during this comparison.
The runner fails on skipped comparisons or missing required tests.

## HTTP endpoints

`java -jar server/bin/java/multica-server.jar` listens on `127.0.0.1:${PORT:-8081}`.
Set `SERVER_ADDRESS` to bind another interface.
Use a separate `PORT` for Go. The following routes can be exercised directly on the Java listener.
They receive no traffic from Go automatically.

| Method | Paths |
| --- | --- |
| GET | `/health`, `/readyz`, `/healthz`, `/health/realtime`, `/api/config`, `/api/avatars/{sig}/{*key}`, `/api/themes/store` |
| GET | `/api/share-links/{code}`, `/api/site/star`, `/api/github/callback`, `/api/webhooks/wecom/{installationId}` |
| POST | `/api/site/star/turns`, `/api/contact-sales`, `/auth/logout`, `/api/autopilot-webhooks/{token}`, `/api/webhooks/github`, `/api/webhooks/vcs/{connectionId}`, `/api/webhooks/stripe`, `/api/webhooks/lark/{installationId}`, `/api/webhooks/slack/{installationId}`, `/api/webhooks/telegram/{installationId}`, `/api/webhooks/wecom/{installationId}` |
| GET, OPTIONS | `/.well-known/oauth-protected-resource` and its subpaths, `/.well-known/oauth-authorization-server`, `/.well-known/openid-configuration` |
| GET | `/oauth/authorize` redirects to the configured web app |
| POST, OPTIONS | `/oauth/register`, `/oauth/token`, `/oauth/revoke` |

`DATABASE_URL` accepts a PostgreSQL URI with a host. The active server defaults to 25 maximum and
five minimum connections. A comparison process keeps zero idle connections by default.
Set `DATABASE_MAX_CONNS` and `DATABASE_MIN_CONNS` or use the Go pool options in the URL.

Set `DATABASE_REPLICA_URL` to enable the same eventual reads as Go. The replica pool defaults to
10 maximum and zero minimum connections, configurable with `DATABASE_REPLICA_MAX_CONNS` and
`DATABASE_REPLICA_MIN_CONNS`. Connections must be read-only. Set `target_session_attrs=standby`
in the URL to require recovery mode. Authorization, writes, existing transactions and incremental
message and comment reads stay on the primary. A recovery conflict retries once on the primary.
Connectivity failures also suspend replica traffic for two seconds before one trial request.
Use `multica_db_read_routes_total` and `multica_db_pool_*` on the metrics listener to check routing.
The replica integration test uses two isolated schemas by default. Set
`MULTICA_TEST_REPLICA_DATABASE_URL` to another migrated, writable test database to split the fixtures.

Use `REDIS_URL` for shared public rate limits.
The Redis client accepts `redis://` and `rediss://` with a database path or a `db` query parameter.
For a cluster set `REDIS_CLUSTER_MODE=true` and use database zero. Separate seed addresses with commas.
Unix sockets and other Redis query options are unsupported. Unset `REDIS_URL` for single-node operation.
Match `FRONTEND_ORIGIN`, `CORS_ALLOWED_ORIGINS`, `MULTICA_PUBLIC_URL`, `MULTICA_APP_URL`, the plugin origin,
cookie settings, trusted proxies and feature flags with the Go server.
MCP registration shares the Go Redis counter. Set `RATE_LIMIT_MCP_OAUTH_DCR` to control registrations per IP per hour.
Set `COMMIT` and `VERSION` or JVM properties `-Dmultica.commit=...` and `-Dmultica.version=...` for build metadata.

## Direct authentication and workspace APIs

To compare direct requests, configure the same `JWT_SECRET`, `AUTH_TOKEN_TTL`, `COOKIE_DOMAIN`,
`MULTICA_VERIFICATION_CODE_SECRET` and access and signup policies on both processes.
Without a signing key, the direct login and authenticated endpoints return 503.
For cookie writes echo a CSRF cookie in `X-CSRF-Token`. Bearer sessions and personal access tokens
can use the routes below. Supply `X-Workspace-ID` on workspace requests without a workspace ID in the path.
The delegated routes listed in the next section can also be called directly with these credentials.

| Area | Additional direct routes |
| --- | --- |
| Login | POST `/auth/send-code`, `/auth/verify-code`, `/auth/google`, `/api/auth/refresh`, `/api/cli-token` |
| Profile | GET, PATCH and DELETE `/api/me`, account deletion flow, feedback, client usage, theme store, onboarding, cloud waitlist, release notes and star prompt actions |
| Personal access tokens | GET and POST `/api/tokens`, POST `/api/tokens/current/renew`, DELETE `/api/tokens/{id}` |
| Workspaces | Create, edit, delete, leave, members, invitations, share links and cloud seat synchronization under `/api/workspaces` |
| Inbox | List, count, summary, archive pages and facets, snoozed items, individual and bulk updates under `/api/inbox` |
| Preferences and pins | `/api/issue-view-preferences`, auto-archive prompt, `/api/pins`, `/api/chat/pinned-agents`, workspace pin |
| Organization | Label and issue view mutations, invitation acceptance, decline and revocation, share link acceptance, rotation and revocation |
| Projects | Create, edit, archive, restore, delete, join, manage members, search, private project overview, activity, subscriptions, resources and optional folders |
| Issues | List, query, search, grouping, table rows, groups, facets, saved views, detail, create, edit, delete, batch mutations, cross-workspace move, collaboration tickets, pull requests, environments, wakeups, children, child progress, duplicates, attachment inventory and timeline |
| Issue updates | Metadata, labels, reactions, property values, subscribers, subscribe, unsubscribe, subtree opt-out, undo, read and unread |
| Properties | List, create, read, change and archive definitions under `/api/properties` |
| Comments | List, create, edit, delete, sub-issue conversion, pinned comments, idempotency lookup and comment pin, resolution and reaction changes |
| Tasks and wakeups | Issue active tasks, run history, cancel, rerun, reassign, transcript purge, usage, per-task messages, context receipts and system wakeups |
| Attachments | Upload, metadata, download, thumbnail and delete under `/api/upload-file` and `/api/attachments`, plus signed public avatars |
| Agents | List, detail, create, edit, archive, restore, working agents, labels, assigned skills, KMS-enveloped environment and MCP servers, runtime skill selection, activity and task history |
| Agent Builder | List and create sessions, change runtime, save a draft |
| Daemon and runtimes | Daemon registration, heartbeat, workspaces, batch task claim, task lifecycle, `/api/daemon/ws`, runtime CRUD, visibility revocation, usage analytics, local skills, model discovery, CLI updates, custom runtime profiles and Qoder Cloud Agents |
| Chat and realtime | Chat sessions, idempotent message submission, steering supplements, transcript pagination, draft restores, Mika onboarding, chat wakeups and `/ws` |
| Autopilots | CRUD, collaborators, schedule and webhook triggers, manual trigger, run history and public webhook delivery |
| Channels, VCS and billing | DingTalk, Lark, Slack, Telegram, WeCom and Weixin integrations, GitHub and self-hosted VCS connections and webhooks, and cloud billing and subscription proxies |
| Squads | List, involved IDs, detail, create, edit, archive, briefs, roster, member status and role changes |
| Quick actions | List, create, edit, delete, render a preview and execute on an issue |
| Search index | Manifest, initial snapshot and incremental changes under `/api/search-index` |
| MCP | Call logs, OAuth consent and grant management, workspace MCP server settings |
| Skills | Catalog, create, edit, delete, remote import and refresh, supporting files, labels, version history, restore and ClawHub search |
| Issue statuses | Create, update, reorder and archive under `/api/issue-statuses` |
| Workflows | Create, update, delete, handoffs and brief under `/api/issue-workflows`, switch via POST `/api/projects/{id}/workflow` |
| Documents | Create, edit, move, delete, search, reorder, collaboration ticket, versions, discussion comments, thread resolution and task runs under `/api/docs`, plus folder CRUD and move |
| Dashboard | Daily, agent and squad reports for usage, runtime and failures under `/api/dashboard` (including cloud entitlement checks when `MULTICA_CLOUD_URL` is configured) |

Verification messages use `SMTP_HOST` and the associated SMTP settings, or `RESEND_API_KEY`.
With no mail provider, code requests return 503 unless a six-digit `MULTICA_DEV_VERIFICATION_CODE` is explicitly set
in a local, development or test environment. Codes are never printed. A verification row must still be active.
Google login uses `GOOGLE_CLIENT_ID`, `GOOGLE_CLIENT_SECRET` and `GOOGLE_REDIRECT_URI`.

Signed CloudFront cookies require `COOKIE_DOMAIN`, `CLOUDFRONT_DOMAIN`, `CLOUDFRONT_KEY_PAIR_ID` and an RSA key.
Use a Secrets Manager name in `CLOUDFRONT_PRIVATE_KEY_SECRET` or a base64 PEM in `CLOUDFRONT_PRIVATE_KEY`.
A specified secret takes precedence. A key load failure disables signing.

Object storage uses local disk under `LOCAL_STORAGE_DIR` when `S3_BUCKET` is empty, or S3 when `S3_BUCKET` is configured.
With the `stable_attachment_urls` client capability, download links use `MULTICA_PUBLIC_URL` or a relative path if unset.
For signed CloudFront links, `ATTACHMENT_DOWNLOAD_URL_TTL` accepts a positive Go duration and defaults to 30 minutes.
A link that requires signing returns 503 if it cannot be signed safely.

Direct task tokens (`mat_`) require an active database task and a handler marked with `@TaskPermission`.
The server validates workspace selectors and checks the participants' roles and project access.
Triggers can access their own preferences and pins. Inbox access also requires runtime ownership.
Task tokens cannot delete notifications. Unmarked routes refuse them. Plugin callbacks, the MCP gateway and connected apps validate their own token classes.

Keep production clients on Go during comparison. Set both `COLLAB_INTERNAL_URL` and `COLLAB_SECRET` to use
the collaboration service for document and issue edits and flushes. Direct task reads and reads with `flush=true` request a flush.
Configure `COLLAB_CALLBACK_ADDR` on the server that owns the collaboration callbacks. Keep the callback listener on a trusted network.
OAuth consent requires an interactive session. The two servers share authorization codes, grants and token digests.
The comparison exchanges codes and rotates refresh tokens in both directions on an isolated database.
Direct inbox summaries for workspace-bound personal tokens are restricted to their bound workspace.

When `MULTICA_DATA_KEY_KMS_KEY_ID` is set, the Java keyring uses AWS KMS for the same data keys as the Go server.
The primary and worker roles check for encrypted agent settings before startup. Without KMS configuration
they refuse to start if keys or sealed settings are present. If the first key appears after startup,
the five-minute watcher blocks new plaintext secret writes and closes that instance. Configure all
writers before adding a key. Standalone comparison processes retain lazy database initialization.
Skill updates accept `base_revision` and return 409 on a conflict. Reload the skill before retrying.
Cloud workspace and entitlement checks talk to `MULTICA_CLOUD_URL` with `MULTICA_CLOUD_INTERNAL_TOKEN` when configured.

## Chat follow-up suggestions

Set `MULTICA_LLM_BASE_URL` for a compatible chat completions endpoint or `MULTICA_LLM_API_KEY`
for the default endpoint. With both settings empty, automatic suggestions stay off. The selected
provider receives up to six messages for eligible chat replies, including the latest answer and
the input it answered, plus previous suggestion labels. Channel-ingested turns and silent outcomes
do not trigger automatic generation. Use a loopback endpoint in tests.

`MULTICA_LLM_DEFAULT_MODEL` selects the model. The retry budget `MULTICA_LLM_MAX_RETRIES`
defaults to 2 and accepts 0 through 5. Enable `MULTICA_LLM_DISABLE_THINKING` only for providers
that support `chat_template_kwargs.enable_thinking`. A suggestion pass has an eight-second deadline.
A failed refresh keeps existing suggestions and signals the failure to the chat owner.

## Realtime updates

Java accepts authenticated WebSocket connections on `/ws`. With `MULTICA_JAVA_PRIMARY=true` or
`MULTICA_JAVA_FULL_REALTIME_HUB=true`, the full hub uses `REDIS_URL` to relay workspace, member,
issue and private transport events across servers. It supports sharded, dual and legacy modes.
Use sharded mode with Redis Cluster. Without Redis, delivery stays local. Keep shard count, replay
and retention settings consistent across instances.

For a comparison process with the full hub off, send selected updates to an existing Go WebSocket server with
`MULTICA_JAVA_REALTIME_RELAY=true` and supply `REDIS_URL`. Both services must use the same Redis database,
`REALTIME_RELAY_MODE=sharded`, shard count (`REALTIME_RELAY_SHARDS`, default 8), stream length and retention settings.
The listener rejects an empty Redis URL or a different relay mode on startup. The comparison uses a single shard
so test markers on the same stream can verify recipient order.

- Pin changes and issue view preferences reach only the member's connections in the current workspace.
- Issue read state and inbox read, archive, snooze and delete actions reach the recipient's connections across workspaces.
- The Java publisher validates the actor, recipient and payload, then appends after commit.
  A failed append logs a warning. It does not repeat the write or reverse the database change.
- Go handles replay, connection membership checks and delivery. Other events, including subscriber changes,
  new inbox notifications, comment updates, agent changes and project activity, stay outside this limited relay.

Unset `MULTICA_JAVA_REALTIME_RELAY` to disable the comparison relay. The full hub takes precedence when enabled.

## Delegating authenticated requests

Start both services with the same random 32-byte hex `MULTICA_JAVA_SECRET` from a secret store.
Set `MULTICA_JAVA_PORT` on the Go server to the Java listener port. Keep client traffic on Go.
Its existing middleware verifies credentials, token scope, workspace membership, guest restrictions and project access.
It sends a signed, time-limited request to the local `POST /internal/dispatch` endpoint.
Never expose this endpoint through a reverse proxy. Client cookies and authorization headers stay in Go.

| Method | Paths under `/api` |
| --- | --- |
| GET | `/workspaces`, `/workspaces/{id}`, `/workspaces/{id}/members`, `/workspaces/{id}/invitations`, `/workspaces/{id}/share-links` |
| GET | `/invitations`, `/invitations/{id}`, `/labels`, `/labels/{id}` |
| GET | `/projects`, `/projects/{id}`, `/projects/{id}/members`, `/projects/{id}/progress` |
| GET | `/issues/unread`, `/issues/subscribed`, `/issue-views`, `/issue-views/{id}` |
| GET | `/docs`, `/docs/{id}`, `/issue-statuses`, `/issue-workflows`, `/issue-workflows/{id}` |
| GET, PUT, PATCH | `/notification-preferences` |

Delegated preference writes require `MULTICA_JAVA_PREFERENCE_WRITES=true` on **both** processes.
They use a unique signed nonce with an in-memory replay check on the local Java process.
An unavailable backend returns 502. After an uncertain write, read back the stored preferences before retrying.
Go can serve oversized reads, requests requiring a live document flush, and reads where project visibility changed.
Go also handles first-read catalog initialization and avatar signing.

To roll back, unset `MULTICA_JAVA_PORT` and restart Go before stopping Java.
Remove any direct Java routes from the proxy first. No schema rollback is needed.

## Route inventory and process ownership

The router comparison checks 708 method and path registrations against Spring MVC, request filters and
the servlet container. The standard build omits the six project-folder mappings. With the extension,
700 entries reach application code. These include the plugin bridge, MCP gateway and connected apps.
Tomcat rejects TRACE and CONNECT at each of the four MCP aliases. Their eight entries are transport
restrictions. Mapping coverage alone does not demonstrate complete response or side-effect parity.

Keep the Go command as the default writer during comparison. The Java scheduler and per-replica workers
use `MULTICA_JAVA_WORKERS`. Domain-event consumers use `MULTICA_JAVA_DOMAIN_LISTENERS`. Both settings
and `MULTICA_JAVA_FULL_REALTIME_HUB` can override the primary role independently with `true` or `false`.
Use an isolated database when exercising recovery, billing, notifications, cleanup and delivery workers.

Set `DO_NOT_TRACK=1` or `DO_NOT_TRACK=true` to disable self-host telemetry and the member delegation
ledger. Keep it set during comparisons and integration tests. With workers enabled and no opt-out,
one server sends a daily deployment snapshot using the same instance identity, pending bytes and
PostgreSQL leadership lock as Go. See the [environment variable guide](../../apps/docs/content/docs/environment-variables.mdx)
for the fixed destination and scope. `ANALYTICS_DISABLED` is a separate client analytics setting.
With workers enabled and `MULTICA_VCS_SECRET_KEY` configured, one process supervises managed Qoder Cloud Agents.
It holds a dedicated PostgreSQL session lock, registers each workspace against the local API and uses the
encrypted connection journal to resume active runs. Keep the key and API loopback address available.
An unresolved session creation requires checking the provider before retrying. Task-scoped credentials
stay in memory, so the bridge reports any interrupted file or issue delivery that needs attention.

Start the loopback maintenance listener with `MAINTENANCE_PORT` and the metrics listener with `METRICS_ADDR`.
Neither endpoint is published on the main API socket. Keep both ports private. With collaboration
configured, primary mode defaults to `COLLAB_CALLBACK_ADDR=:8096`. Bind this to the loopback interface
when the collaboration service runs on the same machine.

For a rollback, stop new requests, drain outstanding Java writes and stop its consumers before enabling
the corresponding Go workers. Both implementations share the schema and task queues. The Go migration
command, CLI, daemon executable and standalone tools remain the supported binaries.
