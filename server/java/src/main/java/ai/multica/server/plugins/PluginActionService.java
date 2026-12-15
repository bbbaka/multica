package ai.multica.server.plugins;

import ai.multica.server.UuidV7;
import ai.multica.server.auth.AccountPolicy;
import ai.multica.server.auth.Authentication;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskAccess;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.plugins.PluginCallbackTokens.CallbackGrant;
import ai.multica.server.plugins.PluginCallbackTokens.HookActor;
import ai.multica.server.plugins.PluginContract.ConfigField;
import ai.multica.server.plugins.PluginContract.Hook;
import ai.multica.server.plugins.PluginContract.Manifest;
import ai.multica.server.plugins.PluginManagementService.PluginInstallationRow;
import ai.multica.server.plugins.PluginOutboundClient.HookTimeoutException;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WakeupWrite;
import ai.multica.server.reads.WorkspaceAccess;
import ai.multica.server.reads.WorkspaceEvent;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.Date;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Implements caller authorization ({@code /api/plugin-bridge/v1/*} session/PAT/task-token
 * vs {@code /v1/*} {@code mpi_}/{@code mpc_} bearer token), all 10 dual-mounted Public API v1
 * actions, and synchronous {@code ui}/{@code manual} HTTP hook execution.
 */
@Service
public class PluginActionService {
    private static final Logger LOG = LoggerFactory.getLogger(PluginActionService.class);
    public static final String INSTALLATION_HEADER = "X-Multica-Plugin-Installation";
    public static final int MAX_TEXT_FIELD_CODE_POINTS = 65_536;
    public static final int COMMENT_BODY_MAX_BYTES = 3 * (4 * MAX_TEXT_FIELD_CODE_POINTS) + (64 * 1024); // 851,968
    public static final int MAX_COMMENTS_PER_READ = 200;

    public static final int MAX_STORAGE_KEY_BYTES = 1024;
    public static final int MAX_STORAGE_VALUE_BYTES = 100 * 1024; // 102,400
    public static final int MAX_STORAGE_KEYS = 1000;
    public static final long MAX_STORAGE_TOTAL_BYTES = 5L * 1024 * 1024; // 5,242,880

    private static final int HOOK_RATE_LIMIT = 120;
    private static final Duration HOOK_RATE_WINDOW = Duration.ofMinutes(1);
    private static final Duration HOOK_DEFAULT_TIMEOUT = Duration.ofSeconds(10);

    private static final Set<String> BUILT_IN_STATUSES = Set.of(
            "backlog", "todo", "in_progress", "in_review", "done", "blocked", "cancelled");

    private static final DateTimeFormatter RFC3339_UTC =
            DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss'Z'").withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter NANO_LOCAL = new DateTimeFormatterBuilder()
            .appendPattern("uuuu-MM-dd'T'HH:mm:ss")
            .appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true)
            .appendOffsetId()
            .toFormatter()
            .withZone(ZoneId.systemDefault());
    static final DateTimeFormatter NANO_UTC = NANO_LOCAL.withZone(ZoneOffset.UTC);

    private static final SqlcQueries PLUGIN_SQL = SqlcQueries.load("plugin.sql");
    private static final String GET_INSTALLATION = PLUGIN_SQL.statement("GetPluginInstallation", "id");
    private static final String GET_INSTALLATION_BY_TOKEN_HASH =
            PLUGIN_SQL.statement("GetPluginInstallationByTokenHash", "token_hash");
    private static final String COUNT_RECENT_INVOCATIONS = PLUGIN_SQL.statement(
            "CountRecentPluginInvocations", "installation_id", "hook_key", "created_at");
    private static final String COUNT_FAILURES = PLUGIN_SQL.statement(
            "CountRecentPluginFailures", "installation_id", "hook_key", "since");
    private static final String CREATE_INVOCATION = PLUGIN_SQL.statement(
            "CreatePluginInvocation",
            "installation_id",
            "workspace_id",
            "hook_key",
            "trigger",
            "status",
            "attempt",
            "latency_ms");
    private static final String UPSERT_STORAGE = PLUGIN_SQL.statement(
            "UpsertPluginStorageValue", "installation_id", "scope_type", "scope_id", "key", "value");
    private static final String GET_STORAGE = PLUGIN_SQL.statement(
            "GetPluginStorageValue", "installation_id", "scope_type", "scope_id", "key");
    private static final String LIST_STORAGE_KEYS =
            PLUGIN_SQL.statement("ListPluginStorageKeys", "installation_id", "scope_type", "scope_id");
    private static final String DELETE_STORAGE = PLUGIN_SQL.statement(
            "DeletePluginStorageValue", "installation_id", "scope_type", "scope_id", "key");
    private static final String GET_STORAGE_USAGE = PLUGIN_SQL.statement(
            "GetPluginStorageUsage", "installation_id", "scope_type", "scope_id", "key");

    private static final SqlcQueries ISSUE_SQL = SqlcQueries.load("issue.sql");
    private static final String LOCK_ISSUE_FOR_DESC =
            ISSUE_SQL.statement("LockIssueForDescriptionUpdate", "id", "workspace_id");
    private static final String UPDATE_ISSUE = ISSUE_SQL.statement("UpdateIssue", "id");

    private static final SqlcQueries COMMENT_SQL = SqlcQueries.load("comment.sql");
    private static final String LIST_COMMENTS_FOR_ISSUE =
            COMMENT_SQL.statement("ListCommentsForIssue", "issue_id", "workspace_id", "limit");
    private static final String CREATE_COMMENT = COMMENT_SQL.statement("CreateComment");

    private static final SqlcQueries TASK_MSG_SQL = SqlcQueries.load("task_message.sql");
    private static final String LIST_TASK_MESSAGES = TASK_MSG_SQL.statement("ListTaskMessages", "task");
    private static final String LIST_TASK_MESSAGES_SINCE =
            TASK_MSG_SQL.statement("ListTaskMessagesSince", "task", "seq");
    private static final String GET_AGENT_TOOL_READERS =
            SqlcQueries.load("agent.sql").statement("GetAgentToolDetailsReaders", "agent");

    private static final UUID NO_PROJECT = new UUID(0, 0);

    private final JdbcClient jdbc;
    private final TransactionTemplate transactions;
    private final ObjectMapper json;
    private final Environment env;
    private final AccountPolicy accountPolicy;
    private final WorkspaceAccess workspaceAccess;
    private final TaskAccess taskAccess;
    private final PluginManagementService management;
    private final PluginCallbackTokens callbacks;
    private final PluginOutboundClient outbound;
    private final ApplicationEventPublisher events;

    public PluginActionService(
            JdbcClient jdbc,
            TransactionTemplate transactions,
            ObjectMapper json,
            Environment env,
            AccountPolicy accountPolicy,
            WorkspaceAccess workspaceAccess,
            TaskAccess taskAccess,
            PluginManagementService management,
            PluginCallbackTokens callbacks,
            PluginOutboundClient outbound,
            ApplicationEventPublisher events) {
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.json = json;
        this.env = env;
        this.accountPolicy = accountPolicy;
        this.workspaceAccess = workspaceAccess;
        this.taskAccess = taskAccess;
        this.management = management;
        this.callbacks = callbacks;
        this.outbound = outbound;
        this.events = events;
    }

    // =========================================================================
    // Caller, Actor & Public API v1 Wire DTOs
    // =========================================================================

    public record PluginActor(
            String type,
            UUID id,
            String memberRole,
            List<UUID> hiddenProjectIds) {
        public boolean isMember() {
            return "member".equals(type);
        }
    }

    public record AuthorizedCaller(
            PluginInstallationRow installation,
            UUID workspaceId,
            List<String> grantedScopes,
            UUID issueScope,
            PluginActor actor) {}

    public record WorkspaceSummaryRow(UUID id, String name, String slug, String issuePrefix) {}

    public record DbIssueRow(
            UUID id,
            UUID workspaceId,
            int number,
            String title,
            String description,
            String status,
            String priority,
            String assigneeType,
            UUID assigneeId,
            String creatorType,
            UUID creatorId,
            UUID parentIssueId,
            UUID projectId,
            double position,
            Integer stage,
            Date startDate,
            Date dueDate,
            Timestamp createdAt,
            Timestamp updatedAt,
            long revision,
            Timestamp lastActivityAt,
            String metadataJson,
            String propertiesJson) {}

    @JsonPropertyOrder({"id", "name", "slug"})
    public record ContextWorkspace(
            @JsonProperty("id") String id,
            @JsonProperty("name") String name,
            @JsonProperty("slug") String slug) {}

    @JsonPropertyOrder({"id", "name"})
    public record ContextUser(
            @JsonProperty("id") String id,
            @JsonProperty("name") String name) {}

    @JsonPropertyOrder({"id", "identifier", "title"})
    public record ContextIssue(
            @JsonProperty("id") String id,
            @JsonProperty("identifier") String identifier,
            @JsonProperty("title") String title) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    @JsonPropertyOrder({"workspace", "user", "issue", "config", "granted_net_domains", "actor"})
    public record PublicContextResponse(
            @JsonProperty("workspace") ContextWorkspace workspace,
            @JsonProperty("user") ContextUser user,
            @JsonProperty("issue") ContextIssue issue,
            @JsonInclude(JsonInclude.Include.ALWAYS) @JsonProperty("config") Map<String, Object> config,
            @JsonInclude(JsonInclude.Include.ALWAYS) @JsonProperty("granted_net_domains")
                    List<String> grantedNetDomains,
            @JsonProperty("actor") String actor) {}

    @JsonPropertyOrder({
        "id", "workspace_id", "number", "identifier", "title", "description", "status",
        "status_category", "priority", "assignee_type", "assignee_id", "creator_type",
        "creator_id", "parent_issue_id", "project_id", "position", "stage", "start_date",
        "due_date", "created_at", "updated_at", "revision", "last_activity_at", "metadata", "properties"
    })
    public record PublicIssueResponse(
            @JsonProperty("id") String id,
            @JsonProperty("workspace_id") String workspaceId,
            @JsonProperty("number") int number,
            @JsonProperty("identifier") String identifier,
            @JsonProperty("title") String title,
            @JsonInclude(JsonInclude.Include.ALWAYS) @JsonProperty("description") String description,
            @JsonProperty("status") String status,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) @JsonProperty("status_category") String statusCategory,
            @JsonProperty("priority") String priority,
            @JsonInclude(JsonInclude.Include.ALWAYS) @JsonProperty("assignee_type") String assigneeType,
            @JsonInclude(JsonInclude.Include.ALWAYS) @JsonProperty("assignee_id") String assigneeId,
            @JsonProperty("creator_type") String creatorType,
            @JsonProperty("creator_id") String creatorId,
            @JsonInclude(JsonInclude.Include.ALWAYS) @JsonProperty("parent_issue_id") String parentIssueId,
            @JsonInclude(JsonInclude.Include.ALWAYS) @JsonProperty("project_id") String projectId,
            @JsonProperty("position") double position,
            @JsonInclude(JsonInclude.Include.ALWAYS) @JsonProperty("stage") Integer stage,
            @JsonInclude(JsonInclude.Include.ALWAYS) @JsonProperty("start_date") String startDate,
            @JsonInclude(JsonInclude.Include.ALWAYS) @JsonProperty("due_date") String dueDate,
            @JsonProperty("created_at") String createdAt,
            @JsonProperty("updated_at") String updatedAt,
            @JsonProperty("revision") long revision,
            @JsonInclude(JsonInclude.Include.ALWAYS) @JsonProperty("last_activity_at") String lastActivityAt,
            @JsonInclude(JsonInclude.Include.ALWAYS) @JsonProperty("metadata") Map<String, Object> metadata,
            @JsonInclude(JsonInclude.Include.ALWAYS) @JsonProperty("properties") Map<String, Object> properties) {}

    public record PublicIssueWithEtag(PublicIssueResponse issue, String etag) {}

    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    @JsonPropertyOrder({"id", "author_type", "author_id", "content", "type", "parent_id", "created_at", "deleted_at"})
    public record PublicCommentResponse(
            @JsonProperty("id") String id,
            @JsonProperty("author_type") String authorType,
            @JsonProperty("author_id") String authorId,
            @JsonInclude(JsonInclude.Include.ALWAYS) @JsonProperty("content") String content,
            @JsonProperty("type") String type,
            @JsonProperty("parent_id") String parentId,
            @JsonProperty("created_at") String createdAt,
            @JsonProperty("deleted_at") String deletedAt) {}

    @JsonPropertyOrder({"comments"})
    public record PublicCommentListResponse(
            @JsonProperty("comments") List<PublicCommentResponse> comments) {}

    @JsonPropertyOrder({"key", "size_bytes", "updated_at"})
    public record PublicStorageKey(
            @JsonProperty("key") String key,
            @JsonProperty("size_bytes") long sizeBytes,
            @JsonProperty("updated_at") String updatedAt) {}

    @JsonPropertyOrder({"keys"})
    public record PublicStorageKeyListResponse(
            @JsonProperty("keys") List<PublicStorageKey> keys) {}

    @JsonPropertyOrder({"value"})
    public record PublicStorageValueResponse(
            @JsonProperty("value") String value) {}

    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    @JsonPropertyOrder({"status", "output", "error", "latency_ms", "hook_key", "trigger", "attempts"})
    public record HookResultResponse(
            @JsonProperty("status") String status,
            @JsonInclude(JsonInclude.Include.NON_NULL) @JsonProperty("output") JsonNode output,
            @JsonProperty("error") String error,
            @JsonProperty("latency_ms") int latencyMs,
            @JsonProperty("hook_key") String hookKey,
            @JsonProperty("trigger") String trigger,
            @JsonProperty("attempts") int attempts) {}

    public record PatchIssueInput(
            @JsonProperty("expected_revision") Long expectedRevision,
            @JsonProperty("title") String title,
            @JsonProperty("description") String description) {}

    public record CreateCommentInput(
            @JsonProperty("content") String content,
            @JsonProperty("parent_id") String parentId) {}

    public record PutStorageInput(
            @JsonProperty("value") String value) {}

    public record InvokeHookInput(
            @JsonProperty("trigger") String trigger,
            @JsonProperty("issue_id") String issueId,
            @JsonProperty("input") JsonNode input) {}

    // =========================================================================
    // Caller & Actor Authorization
    // =========================================================================

    /**
     * Authorizes a browser/PAT/task-token request arriving on {@code /api/plugin-bridge/v1/*}.
     */
    public AuthorizedCaller authorizeBridgeCaller(HttpServletRequest request, String requiredScope) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        if (userId == null) {
            throw new PluginException(PluginErrorKind.FORBIDDEN, "unauthorized", "missing authenticated user");
        }
        String installationHeader = request.getHeader(INSTALLATION_HEADER);
        PluginInstallationRow installation = loadAndCheckInstallation(installationHeader, requiredScope);
        UUID workspaceId = installation.workspaceId();

        TaskActor taskActor = TaskActor.from(request);
        if (taskActor != null) {
            if (!workspaceId.equals(taskActor.workspaceId())) {
                throw new PluginException(
                        PluginErrorKind.FORBIDDEN, "forbidden", "task token is bound to a different workspace");
            }
            TaskAccess.Scope scope;
            try {
                scope = taskAccess.scope(taskActor);
            } catch (TaskAccess.Denied e) {
                if (e.status() == 404) {
                    throw new PluginException(PluginErrorKind.NOT_FOUND, "not_found", "workspace not found");
                }
                throw new PluginException(PluginErrorKind.FORBIDDEN, "forbidden", e.getMessage());
            }
            if ("guest".equals(scope.role())) {
                throw new PluginException(
                        PluginErrorKind.FORBIDDEN, "guest_not_allowed", "guests cannot use Plugins");
            }
            return new AuthorizedCaller(
                    installation,
                    workspaceId,
                    management.decodeScopesList(installation.grantedScopesJson()),
                    null,
                    new PluginActor("member", userId, scope.role(), scope.hiddenProjectIds()));
        }

        UUID boundPatWorkspace = (UUID) request.getAttribute(Authentication.WORKSPACE);
        if (boundPatWorkspace != null && !workspaceId.equals(boundPatWorkspace)) {
            throw new PluginException(
                    PluginErrorKind.FORBIDDEN, "forbidden", "token is bound to a different workspace");
        }

        String role = workspaceAccess.role(workspaceId, userId);
        if (role == null) {
            throw new PluginException(PluginErrorKind.NOT_FOUND, "not_found", "workspace not found");
        }
        if ("guest".equals(role)) {
            throw new PluginException(
                    PluginErrorKind.FORBIDDEN, "guest_not_allowed", "guests cannot use Plugins");
        }
        List<UUID> hidden = workspaceAccess.hiddenProjects(workspaceId, userId, false);
        if (hidden == null) {
            throw new RuntimeException("failed to resolve project access");
        }
        return new AuthorizedCaller(
                installation,
                workspaceId,
                management.decodeScopesList(installation.grantedScopesJson()),
                null,
                new PluginActor("member", userId, role, hidden));
    }

    /**
     * Authorizes a standing {@code mpi_} or per-invocation {@code mpc_} bearer token on {@code /v1/*}.
     */
    public AuthorizedCaller authorizeTokenCaller(HttpServletRequest request, String requiredScope) {
        String rawToken = (String) request.getAttribute(Authentication.PLUGIN_BEARER_TOKEN);
        if (rawToken == null || (!rawToken.startsWith("mpi_") && !rawToken.startsWith("mpc_"))) {
            throw new PluginException(
                    PluginErrorKind.FORBIDDEN, "invalid plugin token");
        }

        UUID installationId;
        UUID issueScope = null;
        UUID memberUserId = null;

        if (rawToken.startsWith("mpc_")) {
            CallbackGrant grant = callbacks.resolve(rawToken);
            installationId = grant.installationId();
            issueScope = grant.issueId();
            if (grant.actor() != null && "member".equals(grant.actor().type())) {
                memberUserId = grant.actor().userId();
            }
        } else {
            String hash = PluginCrypto.sha256Hex(rawToken.strip());
            PluginInstallationRow found = jdbc.sql(GET_INSTALLATION_BY_TOKEN_HASH)
                    .param("token_hash", hash)
                    .query(PluginManagementService::readInstallationRow)
                    .optional()
                    .orElse(null);
            if (found == null) {
                throw PluginException.forbidden("invalid plugin token");
            }
            if (!found.enabled()) {
                throw PluginException.forbidden("this Plugin is disabled");
            }
            installationId = found.id();
        }

        PluginInstallationRow installation = loadAndCheckInstallation(installationId.toString(), requiredScope);
        UUID workspaceId = installation.workspaceId();
        List<String> scopes = management.decodeScopesList(installation.grantedScopesJson());

        if (memberUserId != null) {
            checkMemberAccountAccess(memberUserId);
            String role = workspaceAccess.role(workspaceId, memberUserId);
            if (role == null) {
                throw new PluginException(
                        PluginErrorKind.FORBIDDEN,
                        "actor_membership_revoked",
                        "the user this callback acts for is no longer a member");
            }
            if ("guest".equals(role)) {
                throw new PluginException(
                        PluginErrorKind.FORBIDDEN, "guest_not_allowed", "guests cannot use Plugins");
            }
            List<UUID> hidden = workspaceAccess.hiddenProjects(workspaceId, memberUserId, false);
            if (hidden == null) {
                throw new RuntimeException("failed to resolve project access");
            }
            return new AuthorizedCaller(
                    installation,
                    workspaceId,
                    scopes,
                    issueScope,
                    new PluginActor("member", memberUserId, role, hidden));
        }

        return new AuthorizedCaller(
                installation,
                workspaceId,
                scopes,
                issueScope,
                new PluginActor("plugin", installation.id(), null, List.of()));
    }

    private void checkMemberAccountAccess(UUID userId) {
        record AccountRow(String email, boolean deleted) {}
        AccountRow account = jdbc.sql("SELECT email, deleted_at IS NOT NULL AS deleted FROM \"user\" WHERE id = ?")
                .param(userId)
                .query((rs, i) -> new AccountRow(rs.getString("email"), rs.getBoolean("deleted")))
                .optional()
                .orElse(null);
        if (account == null || account.deleted()) {
            throw new PluginException(
                    PluginErrorKind.FORBIDDEN,
                    "access_not_allowed",
                    "this account is not allowed to access this instance");
        }
        if (AccountPolicy.disabled(userId.toString(), account.email())
                || !accountPolicy.allows(account.email())) {
            throw new PluginException(
                    PluginErrorKind.FORBIDDEN,
                    "access_not_allowed",
                    "this account is not allowed to access this instance");
        }
    }

    private PluginInstallationRow loadAndCheckInstallation(String installationIdRaw, String requiredScope) {
        if (installationIdRaw == null || installationIdRaw.isBlank()) {
            throw PluginException.invalid("plugin installation is required");
        }
        UUID parsed = ReadContext.parseId(installationIdRaw.strip());
        if (parsed == null) {
            throw PluginException.notFound("plugin installation not found");
        }
        PluginInstallationRow row = jdbc.sql(GET_INSTALLATION)
                .param("id", parsed)
                .query(PluginManagementService::readInstallationRow)
                .optional()
                .orElse(null);
        if (row == null) {
            throw PluginException.notFound("plugin installation not found");
        }
        if (!row.enabled()) {
            throw PluginException.forbidden("this Plugin is disabled");
        }
        List<String> scopes = management.decodeScopesList(row.grantedScopesJson());
        if (requiredScope != null && !requiredScope.isEmpty() && !scopes.contains(requiredScope)) {
            throw PluginException.forbidden("this Plugin was not granted the " + requiredScope + " scope");
        }
        return row;
    }

    public static void requireMemberActor(PluginActor actor) {
        if (!actor.isMember()) {
            throw new PluginException(
                    PluginErrorKind.FORBIDDEN,
                    "member_required",
                    "this endpoint requires a user; the presented token acts as the Plugin itself");
        }
    }

    // =========================================================================
    // Issue Resolution & Resource Loaders
    // =========================================================================

    public WorkspaceSummaryRow loadWorkspace(UUID workspaceId) {
        return jdbc.sql("SELECT id, name, slug, issue_prefix FROM workspace WHERE id = ?")
                .param(workspaceId)
                .query((rs, i) -> {
                    String prefix = rs.getString("issue_prefix");
                    String name = rs.getString("name");
                    return new WorkspaceSummaryRow(
                            rs.getObject("id", UUID.class), name, rs.getString("slug"), prefix == null ? "" : prefix);
                })
                .optional()
                .orElseThrow(() -> new RuntimeException("failed to load the workspace"));
    }

    public DbIssueRow resolveIssueForCaller(AuthorizedCaller caller, String issueRef) {
        if (issueRef == null || issueRef.isBlank()) {
            throw PluginException.notFound("issue not found");
        }
        String trimmed = issueRef.strip();
        DbIssueRow issue = null;

        int dash = trimmed.lastIndexOf('-');
        if (dash > 0 && dash < trimmed.length() - 1) {
            String prefixPart = trimmed.substring(0, dash);
            String numPart = trimmed.substring(dash + 1);
            // Legacy workspaces use a derived prefix for lookup only. Both public DTOs use the stored value.
            if (numPart.matches("[0-9]+") && ReadContext.parseId(trimmed) == null) {
                WorkspaceSummaryRow ws = loadWorkspace(caller.workspaceId());
                String prefix = ws.issuePrefix();
                if (prefix.isEmpty()) {
                    String letters = ws.name().replaceAll("[^a-zA-Z]", "").toUpperCase(Locale.ROOT);
                    prefix = letters.isEmpty() ? "WS" : letters.substring(0, Math.min(3, letters.length()));
                }
                if (!prefixPart.equalsIgnoreCase(prefix)) {
                    throw PluginException.notFound("issue not found");
                }
                try {
                    int number = Integer.parseInt(numPart);
                    if (number > 0) {
                        issue = jdbc.sql("SELECT * FROM issue WHERE workspace_id = ? AND number = ?")
                                .params(caller.workspaceId(), number)
                                .query(PluginActionService::readIssueRow)
                                .optional()
                                .orElse(null);
                    }
                } catch (NumberFormatException ignored) {
                    // Fall through to UUID lookup.
                }
            }
        }

        if (issue == null) {
            UUID parsed = ReadContext.parseId(trimmed);
            if (parsed != null) {
                issue = jdbc.sql("SELECT * FROM issue WHERE id = ? AND workspace_id = ?")
                        .params(parsed, caller.workspaceId())
                        .query(PluginActionService::readIssueRow)
                        .optional()
                        .orElse(null);
            }
        }

        if (issue == null) {
            throw PluginException.notFound("issue not found");
        }
        if (caller.issueScope() != null && !caller.issueScope().equals(issue.id())) {
            throw PluginException.notFound("issue not found");
        }
        if (caller.actor().isMember()) {
            UUID projectKey = issue.projectId() == null ? NO_PROJECT : issue.projectId();
            if (caller.actor().hiddenProjectIds().contains(projectKey)) {
                throw PluginException.notFound("issue not found");
            }
        }
        return issue;
    }

    // =========================================================================
    // 10 Dual-Mounted Action Operations
    // =========================================================================

    public PublicContextResponse getContext(AuthorizedCaller caller, String optionalIssueId) {
        WorkspaceSummaryRow ws = loadWorkspace(caller.workspaceId());
        ContextUser userDto = null;
        if (caller.actor().isMember()) {
            String name = jdbc.sql("SELECT name FROM \"user\" WHERE id = ?")
                    .param(caller.actor().id())
                    .query(String.class)
                    .optional()
                    .orElseThrow(() -> new RuntimeException("failed to load the user"));
            userDto = new ContextUser(caller.actor().id().toString(), name);
        }
        ContextIssue issueDto = null;
        if (optionalIssueId != null && !optionalIssueId.isEmpty()) {
            DbIssueRow issue = resolveIssueForCaller(caller, optionalIssueId);
            String identifier = (ws.issuePrefix().isEmpty() ? "#" : ws.issuePrefix() + "-") + issue.number();
            issueDto = new ContextIssue(issue.id().toString(), identifier, issue.title());
        }
        Map<String, Object> config = nonSecretConfigForContext(caller.installation());
        List<String> netDomains = PluginContract.netDomains(caller.grantedScopes());
        String actorKind = userDto != null ? "member" : "plugin";
        return new PublicContextResponse(
                new ContextWorkspace(ws.id().toString(), ws.name(), ws.slug()),
                userDto,
                issueDto,
                config,
                netDomains,
                actorKind);
    }

    private Map<String, Object> nonSecretConfigForContext(PluginInstallationRow installation) {
        Map<String, Object> config = management.decodeConfigMap(installation.configJson());
        try {
            Manifest manifest = PluginContract.parseStoredManifest(installation.manifestJson());
            config.keySet().removeIf(k -> {
                ConfigField f = manifest.findConfigField(k);
                return f == null || PluginContract.CONFIG_SECRET.equals(f.type());
            });
        } catch (PluginException ignored) {
            return Map.of();
        }
        return config;
    }

    public PublicIssueWithEtag getIssue(AuthorizedCaller caller, String issueRef) {
        DbIssueRow issue = resolveIssueForCaller(caller, issueRef);
        WorkspaceSummaryRow ws = loadWorkspace(caller.workspaceId());
        return new PublicIssueWithEtag(toPublicIssue(issue, ws.issuePrefix()), formatEtag(issue.revision()));
    }

    PublicIssueWithEtag patchIssue(
            AuthorizedCaller caller, DbIssueRow issue, String ifMatchHeader, PatchIssueInput input) {
        if (input == null || (input.title() == null && input.description() == null)) {
            throw PluginException.invalid("title or description is required");
        }
        Long expectedRevision = parseExpectedRevision(ifMatchHeader, input.expectedRevision());
        if (expectedRevision != null && issue.revision() != expectedRevision) {
            throw new PluginException(
                    PluginErrorKind.CONFLICT, "revision_conflict", "resource changed since it was loaded");
        }

        String nextTitle = null;
        if (input.title() != null) {
            nextTitle = stripNullBytes(input.title());
            if (nextTitle.isEmpty()) {
                throw PluginException.invalid("title must not be empty");
            }
        }
        String nextDescription = input.description() == null ? null : stripNullBytes(input.description());

        final String finalTitle = nextTitle;
        final String finalDescription = nextDescription;
        DbIssueRow updated = transactions.execute(tx -> {
            DbIssueRow locked = jdbc.sql(LOCK_ISSUE_FOR_DESC)
                    .param("id", issue.id())
                    .param("workspace_id", issue.workspaceId())
                    .query(PluginActionService::readIssueRow)
                    .optional()
                    .orElseThrow(() -> PluginException.notFound("issue not found"));

            if (finalDescription != null) {
                checkFieldLimit(
                        "description",
                        finalDescription,
                        locked.description() == null ? "" : locked.description());
            }

            DbIssueRow row = jdbc.sql(UPDATE_ISSUE)
                    .param("id", locked.id())
                    .param("source_task_id", null, Types.OTHER)
                    .param("title", finalTitle, Types.VARCHAR)
                    .param("description", finalDescription, Types.VARCHAR)
                    .param("status", null, Types.VARCHAR)
                    .param("priority", null, Types.VARCHAR)
                    .param("assignee_type", locked.assigneeType(), Types.VARCHAR)
                    .param("assignee_id", locked.assigneeId(), Types.OTHER)
                    .param("position", null, Types.DOUBLE)
                    .param("start_date", locked.startDate(), Types.DATE)
                    .param("due_date", locked.dueDate(), Types.DATE)
                    .param("parent_issue_id", locked.parentIssueId(), Types.OTHER)
                    .param("project_id", locked.projectId(), Types.OTHER)
                    .param("stage", locked.stage(), Types.INTEGER)
                    .param("duplicate_of_issue_id", null, Types.OTHER)
                    .param("expected_revision", expectedRevision, Types.BIGINT)
                    .query(PluginActionService::readIssueRow)
                    .optional()
                    .orElse(null);

            if (row == null) {
                throw new PluginException(
                        PluginErrorKind.CONFLICT, "revision_conflict", "resource changed since it was loaded");
            }
            return row;
        });

        WorkspaceSummaryRow ws = loadWorkspace(caller.workspaceId());
        return new PublicIssueWithEtag(toPublicIssue(updated, ws.issuePrefix()), formatEtag(updated.revision()));
    }

    private static Long parseExpectedRevision(String ifMatchHeader, Long bodyRevision) {
        String header = ifMatchHeader == null ? "" : ifMatchHeader.strip();
        if (header.isEmpty()) {
            if (bodyRevision != null && bodyRevision < 1) {
                throw PluginException.invalid("expected_revision must be a positive integer");
            }
            return bodyRevision;
        }
        if (header.startsWith("W/")) {
            header = header.substring(2).strip();
        }
        if (header.startsWith("\"") && header.endsWith("\"") && header.length() >= 2) {
            header = header.substring(1, header.length() - 1);
        }
        long parsed;
        try {
            parsed = Long.parseLong(header);
        } catch (NumberFormatException e) {
            throw new PluginException(
                    PluginErrorKind.INVALID,
                    "invalid_if_match",
                    "If-Match must contain a positive issue revision");
        }
        if (parsed < 1) {
            throw new PluginException(
                    PluginErrorKind.INVALID,
                    "invalid_if_match",
                    "If-Match must contain a positive issue revision");
        }
        if (bodyRevision != null && bodyRevision != parsed) {
            throw new PluginException(
                    PluginErrorKind.INVALID,
                    "revision_mismatch",
                    "If-Match and expected_revision must identify the same revision");
        }
        return parsed;
    }

    public PublicCommentListResponse listComments(AuthorizedCaller caller, String issueRef) {
        DbIssueRow issue = resolveIssueForCaller(caller, issueRef);
        List<PublicCommentResponse> comments = jdbc.sql(LIST_COMMENTS_FOR_ISSUE)
                .param("issue_id", issue.id())
                .param("workspace_id", caller.workspaceId())
                .param("limit", MAX_COMMENTS_PER_READ)
                .query(PluginActionService::readPublicComment)
                .list();
        return new PublicCommentListResponse(comments);
    }

    PublicCommentResponse createComment(
            AuthorizedCaller caller, DbIssueRow issue, CreateCommentInput input) {
        if (input == null) {
            throw PluginException.invalid("content is required");
        }
        String content = stripNullBytes(input.content() == null ? "" : input.content());
        if (content.isEmpty()) {
            throw PluginException.invalid("content is required");
        }
        checkFieldLimit("content", content, "");

        UUID parentId = null;
        if (input.parentId() != null && !input.parentId().isEmpty()) {
            parentId = ReadContext.parseId(input.parentId().strip());
            if (parentId == null) {
                throw PluginException.invalid("parent_id must be a valid UUID");
            }
            UUID parentIssueId = jdbc.sql("SELECT issue_id FROM comment WHERE id = ?")
                    .param(parentId)
                    .query((rs, i) -> rs.getObject("issue_id", UUID.class))
                    .optional()
                    .orElse(null);
            if (parentIssueId == null || !issue.id().equals(parentIssueId)) {
                throw new PluginException(
                        PluginErrorKind.INVALID, "invalid_parent_comment", "invalid parent comment");
            }
        }

        String authorType = caller.actor().isMember() ? "member" : "plugin";
        UUID authorId = caller.actor().isMember()
                ? caller.actor().id()
                : caller.installation().id();

        UUID commentId = UuidV7.next();
        final UUID finalParentId = parentId;

        record CreatedRow(PublicCommentResponse publicDto, Map<String, Object> eventComment, long issueRevision) {}

        CreatedRow created = jdbc.sql(CREATE_COMMENT)
                .param("id", commentId)
                .param("issue_id", issue.id())
                .param("workspace_id", caller.workspaceId())
                .param("author_type", authorType)
                .param("author_id", authorId)
                .param("content", content)
                .param("type", "comment")
                .param("parent_id", finalParentId, Types.OTHER)
                .param("source_task_id", null, Types.OTHER)
                .param("quick_action_id", null, Types.OTHER)
                .param("via_plugin_id", caller.installation().id(), Types.OTHER)
                .param("actor_source", null, Types.VARCHAR)
                .param("actor_source_label", null, Types.VARCHAR)
                .param("suppressed_agent_ids", null, Types.OTHER)
                .query((rs, i) -> {
                    PublicCommentResponse dto = readPublicComment(rs, i);
                    Map<String, Object> ev = new LinkedHashMap<>();
                    ev.put("id", dto.id());
                    ev.put("issue_id", issue.id().toString());
                    ev.put("workspace_id", caller.workspaceId().toString());
                    ev.put("author_type", dto.authorType());
                    ev.put("author_id", dto.authorId());
                    ev.put("content", dto.content());
                    ev.put("type", dto.type());
                    ev.put("parent_id", finalParentId == null ? null : finalParentId.toString());
                    ev.put("via_plugin_id", caller.installation().id().toString());
                    ev.put("created_at", dto.createdAt());
                    ev.put("updated_at", formatRfc3339Utc(rs.getTimestamp("updated_at")));
                    ev.put("attachments", List.of());
                    ev.put("reactions", List.of());
                    return new CreatedRow(dto, ev, rs.getLong("issue_revision"));
                })
                .single();

        // Publish comment:created event (deliberately WITHOUT @mention agent trigger dispatch).
        Map<String, Object> eventPayload = new LinkedHashMap<>();
        eventPayload.put("comment", created.eventComment());
        eventPayload.put("issue_title", issue.title());
        eventPayload.put("issue_assignee_type", issue.assigneeType());
        eventPayload.put(
                "issue_assignee_id", issue.assigneeId() == null ? null : issue.assigneeId().toString());
        eventPayload.put("issue_status", issue.status());
        eventPayload.put("issue_revision", created.issueRevision());
        WorkspaceEvent.publish(
                events,
                new WorkspaceEvent(
                        "comment:created",
                        caller.workspaceId(),
                        authorType,
                        authorId,
                        eventPayload,
                        null));

        if (finalParentId != null) {
            autoUnresolveThreadOnReply(caller.workspaceId(), issue.id(), finalParentId, authorType, authorId);
        }

        return created.publicDto();
    }

    private void autoUnresolveThreadOnReply(
            UUID workspaceId, UUID issueId, UUID parentId, String actorType, UUID actorId) {
        // Walk up to thread root first.
        UUID rootId = parentId;
        for (int depth = 0; depth < 64; depth++) {
            UUID nextParent = jdbc.sql(
                            "SELECT parent_id FROM comment WHERE id = ? AND issue_id = ? AND workspace_id = ?")
                    .params(rootId, issueId, workspaceId)
                    .query((rs, i) -> rs.getObject("parent_id", UUID.class))
                    .optional()
                    .orElse(null);
            if (nextParent == null) {
                break;
            }
            rootId = nextParent;
        }
        final UUID finalRootId = rootId;
        List<Map<String, Object>> cleared = transactions.execute(tx -> {
            WakeupWrite.bind(jdbc, actorType, actorId, null);
            return jdbc.sql("""
                    WITH RECURSIVE descendants AS (
                        SELECT c.id FROM comment c
                        WHERE c.id = :root_id AND c.issue_id = :issue_id AND c.workspace_id = :workspace_id
                        UNION ALL
                        SELECT child.id FROM comment child
                        JOIN descendants d ON child.parent_id = d.id
                        WHERE child.issue_id = :issue_id AND child.workspace_id = :workspace_id
                    )
                    UPDATE comment
                    SET resolved_at = NULL,
                        resolved_by_type = NULL,
                        resolved_by_id = NULL,
                        revision = revision + 1,
                        updated_at = now()
                    WHERE id IN (SELECT id FROM descendants)
                      AND resolved_at IS NOT NULL
                    RETURNING id, issue_id, author_type, author_id, content, type, parent_id, created_at, updated_at
                    """)
                    .param("root_id", finalRootId)
                    .param("issue_id", issueId)
                    .param("workspace_id", workspaceId)
                    .query((rs, i) -> {
                        Map<String, Object> c = new LinkedHashMap<>();
                        c.put("id", rs.getObject("id", UUID.class).toString());
                        c.put("issue_id", rs.getObject("issue_id", UUID.class).toString());
                        c.put("author_type", rs.getString("author_type"));
                        c.put("author_id", rs.getObject("author_id", UUID.class).toString());
                        c.put("content", rs.getString("content"));
                        c.put("type", rs.getString("type"));
                        UUID pid = rs.getObject("parent_id", UUID.class);
                        c.put("parent_id", pid == null ? null : pid.toString());
                        c.put("created_at", formatRfc3339Utc(rs.getTimestamp("created_at")));
                        c.put("updated_at", formatRfc3339Utc(rs.getTimestamp("updated_at")));
                        return c;
                    })
                    .list();
        });
        if (cleared != null) {
            for (Map<String, Object> c : cleared) {
                WorkspaceEvent.publish(
                        events,
                        new WorkspaceEvent(
                                "comment:unresolved",
                                workspaceId,
                                actorType,
                                actorId,
                                Map.of("comment", c),
                                null));
            }
        }
    }

    public Map<String, Object> listTaskMessages(
            AuthorizedCaller caller, String taskIdStr, String sinceParam, String includeParam) {
        UUID taskId = ReadContext.parseId(taskIdStr == null ? "" : taskIdStr.strip());
        if (taskId == null) {
            throw PluginException.notFound("task not found");
        }

        record TaskScopeRow(
                UUID id,
                UUID agentId,
                UUID agentWorkspaceId,
                UUID issueId,
                UUID issueWorkspaceId,
                UUID issueProjectId,
                UUID chatSessionId,
                UUID chatOwnerId,
                UUID docId,
                UUID docWorkspaceId,
                UUID autopilotRunId,
                UUID autopilotWorkspaceId,
                UUID autopilotProjectId,
                String contextWorkspaceId,
                String contextProjectId,
                String contextParentIssueId) {}

        TaskScopeRow task = jdbc.sql("""
                SELECT t.id, t.agent_id, a.workspace_id AS agent_workspace_id,
                       t.issue_id, i.workspace_id AS issue_workspace_id, i.project_id AS issue_project_id,
                       t.chat_session_id, cs.creator_id AS chat_owner_id,
                       t.doc_id, d.workspace_id AS doc_workspace_id,
                       t.autopilot_run_id, ap.workspace_id AS autopilot_workspace_id, ap.project_id AS autopilot_project_id,
                       t.context->>'workspace_id' AS context_workspace_id,
                       t.context->>'project_id' AS context_project_id,
                       t.context->>'parent_issue_id' AS context_parent_issue_id
                FROM agent_task_queue t
                LEFT JOIN agent a ON a.id = t.agent_id
                LEFT JOIN issue i ON i.id = t.issue_id
                LEFT JOIN chat_session cs ON cs.id = t.chat_session_id
                LEFT JOIN doc d ON d.id = t.doc_id
                LEFT JOIN autopilot_run ar ON ar.id = t.autopilot_run_id
                LEFT JOIN autopilot ap ON ap.id = ar.autopilot_id
                WHERE t.id = :id
                """)
                .param("id", taskId)
                .query((rs, i) -> new TaskScopeRow(
                        rs.getObject("id", UUID.class),
                        rs.getObject("agent_id", UUID.class),
                        rs.getObject("agent_workspace_id", UUID.class),
                        rs.getObject("issue_id", UUID.class),
                        rs.getObject("issue_workspace_id", UUID.class),
                        rs.getObject("issue_project_id", UUID.class),
                        rs.getObject("chat_session_id", UUID.class),
                        rs.getObject("chat_owner_id", UUID.class),
                        rs.getObject("doc_id", UUID.class),
                        rs.getObject("doc_workspace_id", UUID.class),
                        rs.getObject("autopilot_run_id", UUID.class),
                        rs.getObject("autopilot_workspace_id", UUID.class),
                        rs.getObject("autopilot_project_id", UUID.class),
                        rs.getString("context_workspace_id"),
                        rs.getString("context_project_id"),
                        rs.getString("context_parent_issue_id")))
                .optional()
                .orElse(null);

        if (task == null) {
            throw PluginException.notFound("task not found");
        }

        UUID resolvedWorkspaceId = task.issueWorkspaceId() != null
                ? task.issueWorkspaceId()
                : task.docWorkspaceId() != null
                        ? task.docWorkspaceId()
                        : task.autopilotWorkspaceId() != null
                                ? task.autopilotWorkspaceId()
                                : task.contextWorkspaceId() != null
                                        ? ReadContext.parseId(task.contextWorkspaceId())
                                        : task.agentWorkspaceId();

        if (!caller.workspaceId().equals(resolvedWorkspaceId)) {
            throw PluginException.notFound("task not found");
        }
        // Private chat transcripts require the session creator (never plugin-actor or other admins).
        if (task.chatSessionId() != null) {
            if (!caller.actor().isMember()
                    || task.chatOwnerId() == null
                    || !task.chatOwnerId().equals(caller.actor().id())) {
                throw PluginException.notFound("task not found");
            }
        }
        if (caller.issueScope() != null && !caller.issueScope().equals(task.issueId())) {
            throw PluginException.notFound("task not found");
        }
        if (caller.actor().isMember() && !caller.actor().hiddenProjectIds().isEmpty()) {
            List<UUID> taskProjects = new ArrayList<>();
            if (task.issueId() != null) {
                taskProjects.add(task.issueProjectId() == null ? NO_PROJECT : task.issueProjectId());
            } else if (task.autopilotRunId() != null) {
                taskProjects.add(task.autopilotProjectId() == null ? NO_PROJECT : task.autopilotProjectId());
            } else {
                UUID quickProj = ReadContext.parseId(task.contextProjectId());
                if (quickProj != null) {
                    taskProjects.add(quickProj);
                }
                UUID parentIssueId = ReadContext.parseId(task.contextParentIssueId());
                if (parentIssueId != null) {
                    UUID parentProj = jdbc.sql("SELECT project_id FROM issue WHERE id = ? AND workspace_id = ?")
                            .params(parentIssueId, caller.workspaceId())
                            .query((rs, i) -> {
                                UUID p = rs.getObject(1, UUID.class);
                                return p == null ? NO_PROJECT : p;
                            })
                            .optional()
                            .orElse(null);
                    if (parentProj != null) {
                        taskProjects.add(parentProj);
                    }
                }
            }
            for (UUID proj : taskProjects) {
                if (caller.actor().hiddenProjectIds().contains(proj)) {
                    throw PluginException.notFound("task not found");
                }
            }
        }

        int sinceSeq = -1;
        if (sinceParam != null && !sinceParam.isEmpty()) {
            try {
                sinceSeq = Integer.parseInt(sinceParam);
            } catch (NumberFormatException e) {
                throw PluginException.invalid("invalid since parameter");
            }
            if (sinceSeq < 0) {
                throw PluginException.invalid("invalid since parameter");
            }
        }

        // Plugins are code, never one of the human readers in restricted tool_details_visibility.
        boolean allowsToolDetails = jdbc.sql(GET_AGENT_TOOL_READERS)
                .param("agent", task.agentId())
                .query((rs, i) -> !"restricted".equals(rs.getString("tool_details_visibility")))
                .optional()
                .orElse(true);

        boolean includeThinking = !"thinking=false".equals(includeParam);
        String issueIdText = task.issueId() == null ? "" : task.issueId().toString();
        String taskIdText = taskId.toString();

        var stmt = sinceSeq >= 0
                ? jdbc.sql(LIST_TASK_MESSAGES_SINCE).param("task", taskId).param("seq", sinceSeq)
                : jdbc.sql(LIST_TASK_MESSAGES).param("task", taskId);

        List<ObjectNode> rawMessages = stmt.query(
                        (rs, i) -> readTaskMessagePayload(rs, taskIdText, issueIdText, allowsToolDetails))
                .list();

        List<ObjectNode> filtered = new ArrayList<>(rawMessages.size());
        for (ObjectNode m : rawMessages) {
            if (!includeThinking && "thinking".equals(m.path("type").asText(""))) {
                continue;
            }
            filtered.add(m);
        }
        return Map.of("messages", filtered);
    }

    private ObjectNode readTaskMessagePayload(
            ResultSet rs, String taskId, String issueId, boolean allowsToolDetails) throws SQLException {
        String type = rs.getString("type");
        ObjectNode item = json.createObjectNode()
                .put("task_id", taskId)
                .put("seq", rs.getInt("seq"))
                .put("type", type);
        putIfNonEmpty(item, "issue_id", issueId);
        putIfNonEmpty(item, "call_id", rs.getString("call_id"));
        putIfNonEmpty(item, "tool", rs.getString("tool"));
        Timestamp created = rs.getTimestamp("created_at");
        if (created != null) {
            item.put("created_at", NANO_UTC.format(created.toInstant()));
        }
        if (!allowsToolDetails && ("tool_use".equals(type) || "tool_result".equals(type))) {
            return item.put("details_hidden", true);
        }
        putIfNonEmpty(item, "content", rs.getString("content"));
        putIfNonEmpty(item, "output", rs.getString("output"));
        String inputStr = rs.getString("input");
        if (inputStr != null && !inputStr.isBlank()) {
            try {
                JsonNode inputNode = json.readTree(inputStr);
                if (inputNode.isObject() && !inputNode.isEmpty()) {
                    item.set("input", inputNode);
                }
            } catch (JsonProcessingException ignored) {
                // Skip invalid JSON input snapshot.
            }
        }
        Boolean truncated = rs.getObject("output_truncated", Boolean.class);
        if (truncated != null && truncated) {
            item.put("output_truncated", true);
        }
        return item;
    }

    // =========================================================================
    // Storage Operations (workspace & user scopes, quotas -> 507)
    // =========================================================================

    record StorageTarget(String scopeType, UUID scopeId) {}

    StorageTarget resolveStorageTarget(AuthorizedCaller caller, String scopeParam) {
        String requiredScope = "user".equals(scopeParam)
                ? PluginContract.SCOPE_STORAGE_USER
                : PluginContract.SCOPE_STORAGE_WORKSPACE;
        if (!caller.grantedScopes().contains(requiredScope)) {
            throw new PluginException(
                    PluginErrorKind.FORBIDDEN,
                    "missing_scope",
                    "this Plugin was not granted the " + requiredScope + " scope");
        }
        if ("user".equals(scopeParam)) {
            requireMemberActor(caller.actor());
            return new StorageTarget("user", caller.actor().id());
        }
        if ("workspace".equals(scopeParam)) {
            return new StorageTarget("workspace", caller.workspaceId());
        }
        throw PluginException.invalid("storage scope must be \"workspace\" or \"user\"");
    }

    private static void validateStorageKey(String key) {
        if (key == null || key.isEmpty()) {
            throw PluginException.invalid("storage key is required");
        }
        if (key.getBytes(StandardCharsets.UTF_8).length > MAX_STORAGE_KEY_BYTES) {
            throw PluginException.quota("storage key exceeds " + MAX_STORAGE_KEY_BYTES + " bytes");
        }
    }

    public PublicStorageKeyListResponse listStorageKeys(AuthorizedCaller caller, String scopeParam) {
        StorageTarget target = resolveStorageTarget(caller, scopeParam);
        List<PublicStorageKey> keys = jdbc.sql(LIST_STORAGE_KEYS)
                .param("installation_id", caller.installation().id())
                .param("scope_type", target.scopeType())
                .param("scope_id", target.scopeId())
                .query((rs, i) -> new PublicStorageKey(
                        rs.getString("key"),
                        rs.getLong("size_bytes"),
                        formatRfc3339Utc(rs.getTimestamp("updated_at"))))
                .list();
        return new PublicStorageKeyListResponse(keys);
    }

    public PublicStorageValueResponse getStorageValue(AuthorizedCaller caller, String scopeParam, String key) {
        StorageTarget target = resolveStorageTarget(caller, scopeParam);
        validateStorageKey(key);
        String value = jdbc.sql(GET_STORAGE)
                .param("installation_id", caller.installation().id())
                .param("scope_type", target.scopeType())
                .param("scope_id", target.scopeId())
                .param("key", key)
                .query((rs, i) -> rs.getString("value"))
                .optional()
                .orElse(null);
        if (value == null) {
            throw PluginException.notFound("storage key not found");
        }
        return new PublicStorageValueResponse(value);
    }

    void putStorageValue(AuthorizedCaller caller, StorageTarget target, String key, String value) {
        validateStorageKey(key);
        String val = value == null ? "" : value;
        int valBytes = val.getBytes(StandardCharsets.UTF_8).length;

        record UsageRow(long keyCount, long totalBytes) {}
        UsageRow usage = jdbc.sql(GET_STORAGE_USAGE)
                .param("installation_id", caller.installation().id())
                .param("scope_type", target.scopeType())
                .param("scope_id", target.scopeId())
                .param("key", key)
                .query((rs, i) -> new UsageRow(rs.getLong("key_count"), rs.getLong("total_bytes")))
                .single();

        if (valBytes > MAX_STORAGE_VALUE_BYTES) {
            throw PluginException.quota("storage value exceeds " + MAX_STORAGE_VALUE_BYTES + " bytes");
        }
        if (usage.keyCount() + 1 > MAX_STORAGE_KEYS) {
            throw PluginException.quota(
                    "storage scope already holds the maximum of " + MAX_STORAGE_KEYS + " keys");
        }
        if (usage.totalBytes() + valBytes > MAX_STORAGE_TOTAL_BYTES) {
            throw PluginException.quota(
                    "storage scope exceeds its " + MAX_STORAGE_TOTAL_BYTES + " byte budget");
        }

        jdbc.sql(UPSERT_STORAGE)
                .param("installation_id", caller.installation().id())
                .param("scope_type", target.scopeType())
                .param("scope_id", target.scopeId())
                .param("key", key)
                .param("value", val)
                .query((rs, i) -> 1)
                .list();
    }

    public void deleteStorageValue(AuthorizedCaller caller, String scopeParam, String key) {
        StorageTarget target = resolveStorageTarget(caller, scopeParam);
        validateStorageKey(key);
        int affected = jdbc.sql(DELETE_STORAGE)
                .param("installation_id", caller.installation().id())
                .param("scope_type", target.scopeType())
                .param("scope_id", target.scopeId())
                .param("key", key)
                .update();
        if (affected == 0) {
            throw PluginException.notFound("storage key not found");
        }
    }

    // =========================================================================
    // UI, manual and scheduled hook delivery
    // =========================================================================

    HookResultResponse invokeHook(
            AuthorizedCaller caller, Hook hook, String trigger, UUID resolvedIssueId, JsonNode input) {
        return invokeHook(caller, hook, trigger, resolvedIssueId, input, new Delivery(1, null, null, null));
    }

    record Delivery(int attempt, String id, Instant plannedAt, String eventType) {}

    boolean circuitOpen(UUID installationId, String hookKey) {
        try {
            return jdbc.sql(COUNT_FAILURES).param("installation_id", installationId).param("hook_key", hookKey)
                    .param("since", Timestamp.from(Instant.now().minus(Duration.ofMinutes(5))))
                    .query(Long.class).single() >= 5;
        } catch (DataAccessException ignored) {
            return false;
        }
    }

    private AuthorizedCaller hookCaller(PluginInstallationRow installation, PluginActor actor) {
        return new AuthorizedCaller(installation, installation.workspaceId(),
                management.decodeScopesList(installation.grantedScopesJson()), null, actor);
    }

    void invokeBackgroundHook(PluginInstallationRow installation, Hook hook, Delivery delivery, UUID issue, JsonNode input) {
        var caller = hookCaller(installation, new PluginActor("plugin", installation.id(), null, List.of()));
        String trigger = delivery.eventType() == null ? PluginContract.TRIGGER_SCHEDULE : PluginContract.TRIGGER_EVENT;
        invokeHook(caller, hook, trigger, issue, input, delivery);
    }

    /** Agent tools report delivery failures inside the result so a hook outage cannot fail the task. */
    public ObjectNode invokeAgentHook(PluginInstallationRow installation, String hookKey, UUID agentId, JsonNode input) {
        var caller = hookCaller(installation, new PluginActor("agent", agentId, null, List.of()));
        try {
            Hook hook = management.findHook(installation, hookKey);
            return json.valueToTree(invokeHook(caller, hook, PluginContract.TRIGGER_AGENT, null, input));
        } catch (PluginException e) {
            String status = switch (e.kind()) {
                case FORBIDDEN, INCOMPATIBLE, QUOTA -> "refused";
                default -> e.getCause() instanceof HookTimeoutException ? "timeout" : "failed";
            };
            return json.createObjectNode().put("status", status).put("error", truncate500(e.userMessage()));
        }
    }

    private HookResultResponse invokeHook(AuthorizedCaller caller, Hook hook, String trigger,
                                          UUID resolvedIssueId, JsonNode input, Delivery delivery) {
        UUID invocationId = UuidV7.next();

        if (!caller.installation().enabled()) {
            throw PluginException.forbidden("this Plugin is disabled");
        }
        if (hook.triggers() == null || !hook.triggers().contains(trigger)) {
            throw PluginException.forbidden(
                    "hook \"" + hook.key() + "\" does not declare the " + trigger + " trigger");
        }
        if (!PluginContract.TRANSPORT_HTTP.equals(hook.transport().type())) {
            throw PluginException.incompatible(
                    "hook transport \"" + hook.transport().type() + "\" is not supported yet");
        }
        checkHookRateLimit(caller.installation().id(), hook.key());

        long startedNanos = System.nanoTime();
        String status = "ok";
        String errorText = "";
        JsonNode outputNode = null;
        RuntimeException failure = null;

        try {
            outputNode = callHookEndpoint(caller, invocationId, hook, trigger, resolvedIssueId, input, delivery);
        } catch (HookTimeoutException e) {
            status = "timeout";
            errorText = "hook endpoint timed out";
            failure = PluginException.unavailable("hook endpoint timed out", e);
        } catch (PluginException e) {
            status = switch (e.kind()) {
                case FORBIDDEN, QUOTA, INCOMPATIBLE -> "refused";
                default -> "failed";
            };
            errorText = truncate500(e.userMessage());
            failure = e;
        } catch (RuntimeException e) {
            status = "failed";
            errorText = "hook call failed";
            failure = e;
        }

        int latencyMs = (int) Math.max(0L, (System.nanoTime() - startedNanos) / 1_000_000L);
        recordInvocationBestEffort(
                invocationId,
                caller.installation().id(),
                caller.workspaceId(),
                hook.key(),
                trigger,
                status,
                delivery,
                latencyMs,
                errorText);

        if (failure != null) {
            throw failure;
        }
        return new HookResultResponse("ok", outputNode, null, latencyMs, hook.key(), trigger, delivery.attempt());
    }

    private JsonNode callHookEndpoint(
            AuthorizedCaller caller,
            UUID invocationId,
            Hook hook,
            String trigger,
            UUID resolvedIssueId,
            JsonNode input,
            Delivery delivery) {
        List<String> netDomains = PluginContract.netDomains(caller.grantedScopes());
        if (netDomains.isEmpty()) {
            throw PluginException.forbidden("this Plugin was granted no net: scope, so it cannot call out");
        }

        byte[] deploymentKey = PluginCrypto.loadDeploymentKey(env);
        if (deploymentKey == null) {
            throw PluginException.unavailable(
                    "hooks are disabled: MULTICA_PLUGIN_SECRET_KEY is not configured");
        }

        UUID actorId = caller.actor().id();
        String callbackToken = callbacks.issue(
                caller.installation().id(),
                caller.workspaceId(),
                hook.key(),
                trigger,
                new HookActor(caller.actor().type(), actorId),
                resolvedIssueId);
        try {
            Map<String, Object> bodyMap = new LinkedHashMap<>();
            bodyMap.put("version", 1);
            bodyMap.put("invocation_id", invocationId.toString());
            if (delivery.id() != null) {
                bodyMap.put("delivery_id", delivery.id());
                bodyMap.put("schedule", Map.of("planned_at", NANO_UTC.format(delivery.plannedAt())));
            }
            bodyMap.put("attempt", delivery.attempt());
            bodyMap.put("occurred_at", NANO_UTC.format(Instant.now()));
            bodyMap.put("hook_key", hook.key());
            bodyMap.put("trigger", trigger);
            if (delivery.eventType() != null) {
                bodyMap.put("event_type", delivery.eventType());
            }
            bodyMap.put("workspace_id", caller.workspaceId().toString());
            bodyMap.put("installation_id", caller.installation().id().toString());
            if (resolvedIssueId != null) {
                bodyMap.put("issue_id", resolvedIssueId.toString());
            }
            bodyMap.put("actor", Map.of("type", caller.actor().type(), "id", actorId.toString()));
            if (input != null && !input.isMissingNode() && !input.isNull()) {
                bodyMap.put("input", input);
            }
            Map<String, Object> nonSecretCfg = nonSecretConfigForContext(caller.installation());
            if (!nonSecretCfg.isEmpty()) {
                bodyMap.put("config", nonSecretCfg);
            }
            bodyMap.put("callback_token", callbackToken);
            String callbackUrl = resolveCallbackBaseUrl();
            if (!callbackUrl.isEmpty()) {
                bodyMap.put("callback_url", callbackUrl);
            }

            byte[] encodedBody;
            try {
                encodedBody = json.writeValueAsBytes(bodyMap);
            } catch (JsonProcessingException e) {
                throw PluginException.invalid("encode hook request");
            }

            String timestamp = Long.toString(Instant.now().getEpochSecond());
            String signature = PluginCrypto.signHookPayload(
                    deploymentKey, caller.installation().id(), timestamp, encodedBody);

            Map<String, String> headers = new LinkedHashMap<>();
            headers.put("Content-Type", "application/json");
            headers.put("X-Multica-Timestamp", timestamp);
            headers.put("X-Multica-Signature", "v1=" + signature);
            headers.put("X-Multica-Plugin-Installation", caller.installation().id().toString());
            headers.put("User-Agent", "Multica-Hooks/1");

            Duration timeout = hook.timeoutMs() > 0
                    ? Duration.ofMillis(hook.timeoutMs())
                    : HOOK_DEFAULT_TIMEOUT;

            byte[] responseBytes = outbound.postHookJson(
                    hook.transport().url(), netDomains, headers, encodedBody, timeout);
            if (responseBytes == null) {
                return null;
            }
            try {
                return json.readTree(responseBytes);
            } catch (IOException e) {
                throw PluginException.invalid("hook endpoint returned a non-JSON body");
            }
        } finally {
            callbacks.revoke(callbackToken);
        }
    }

    private void checkHookRateLimit(UUID installationId, String hookKey) {
        try {
            Timestamp since = Timestamp.from(Instant.now().minus(HOOK_RATE_WINDOW));
            long count = jdbc.sql(COUNT_RECENT_INVOCATIONS)
                    .param("installation_id", installationId)
                    .param("hook_key", hookKey)
                    .param("created_at", since)
                    .query(Long.class)
                    .single();
            if (count >= HOOK_RATE_LIMIT) {
                throw PluginException.quota(
                        "hook \"" + hookKey + "\" exceeded " + HOOK_RATE_LIMIT + " calls per minute");
            }
        } catch (DataAccessException ignored) {
            // Telemetry read outage does not block hook invocation.
        }
    }

    private void recordInvocationBestEffort(
            UUID id,
            UUID installationId,
            UUID workspaceId,
            String hookKey,
            String trigger,
            String status,
            Delivery delivery,
            int latencyMs,
            String errorText) {
        try {
            jdbc.sql(CREATE_INVOCATION)
                    .param("id", id, Types.OTHER)
                    .param("installation_id", installationId)
                    .param("workspace_id", workspaceId)
                    .param("hook_key", hookKey)
                    .param("trigger", trigger)
                    .param("status", status)
                    .param("event_type", delivery.eventType(), Types.VARCHAR)
                    .param("delivery_id", delivery.id(), Types.VARCHAR)
                    .param("planned_at", delivery.plannedAt() == null ? null : Timestamp.from(delivery.plannedAt()), Types.TIMESTAMP)
                    .param("attempt", delivery.attempt())
                    .param("latency_ms", latencyMs)
                    .param("error", errorText == null || errorText.isEmpty() ? null : truncate500(errorText), Types.VARCHAR)
                    .query((rs, i) -> 1)
                    .list();
        } catch (DataAccessException e) {
            LOG.warn("Failed to record plugin_invocation for hook {}: {}", hookKey, e.getMessage());
        }
    }

    private String resolveCallbackBaseUrl() {
        String api = prop("MULTICA_PLUGIN_API_URL");
        if (api != null && !api.isBlank()) {
            return api.strip().replaceFirst("/+$", "");
        }
        String pub = prop("MULTICA_PUBLIC_URL");
        if (pub != null && !pub.isBlank()) {
            return pub.strip().replaceFirst("/+$", "") + "/v1";
        }
        return "";
    }

    private String prop(String key) {
        String v = env != null ? env.getProperty(key) : null;
        return v != null ? v : System.getenv(key);
    }

    // =========================================================================
    // Mapping & Formatting Helpers
    // =========================================================================

    private PublicIssueResponse toPublicIssue(DbIssueRow i, String issuePrefix) {
        String identifier = issuePrefix + "-" + i.number();
        String statusCategory = BUILT_IN_STATUSES.contains(i.status()) ? i.status() : "";
        return new PublicIssueResponse(
                i.id().toString(),
                i.workspaceId().toString(),
                i.number(),
                identifier,
                i.title(),
                i.description(),
                i.status(),
                statusCategory,
                i.priority(),
                i.assigneeType(),
                i.assigneeId() == null ? null : i.assigneeId().toString(),
                i.creatorType(),
                i.creatorId().toString(),
                i.parentIssueId() == null ? null : i.parentIssueId().toString(),
                i.projectId() == null ? null : i.projectId().toString(),
                i.position(),
                i.stage(),
                i.startDate() == null ? null : i.startDate().toLocalDate().toString(),
                i.dueDate() == null ? null : i.dueDate().toLocalDate().toString(),
                ReadContext.timestamp(i.createdAt()),
                ReadContext.timestamp(i.updatedAt()),
                i.revision(),
                i.lastActivityAt() == null ? null : NANO_LOCAL.format(i.lastActivityAt().toInstant()),
                parseJsonMapOrEmpty(i.metadataJson()),
                parseJsonMapOrEmpty(i.propertiesJson()));
    }

    private Map<String, Object> parseJsonMapOrEmpty(String raw) {
        if (raw == null || raw.isBlank()) {
            return Map.of();
        }
        try {
            Map<String, Object> parsed =
                    json.readValue(raw, new TypeReference<LinkedHashMap<String, Object>>() {});
            return parsed == null ? Map.of() : parsed;
        } catch (IOException e) {
            return Map.of();
        }
    }

    public static void checkFieldLimit(String field, String next, String current) {
        int nextCodePoints = next.codePointCount(0, next.length());
        if (nextCodePoints <= MAX_TEXT_FIELD_CODE_POINTS) {
            return;
        }
        int currentCodePoints = current == null ? 0 : current.codePointCount(0, current.length());
        if (currentCodePoints > MAX_TEXT_FIELD_CODE_POINTS && nextCodePoints <= currentCodePoints) {
            return;
        }
        throw PluginException.invalid(
                field + " must be at most " + MAX_TEXT_FIELD_CODE_POINTS + " characters (got "
                        + nextCodePoints + "); put long content in an attachment");
    }

    private static String stripNullBytes(String s) {
        return s == null ? "" : s.replace("\0", "");
    }

    private static String formatEtag(long revision) {
        return "W/\"" + revision + "\"";
    }

    private static String formatRfc3339Utc(Timestamp ts) {
        return ts == null ? null : RFC3339_UTC.format(ts.toInstant());
    }

    private static void putIfNonEmpty(ObjectNode node, String field, String value) {
        if (value != null && !value.isEmpty()) {
            node.put(field, value);
        }
    }

    private static String truncate500(String s) {
        if (s == null || s.length() <= 500) {
            return s;
        }
        return s.substring(0, 500);
    }

    static DbIssueRow readIssueRow(ResultSet rs, int idx) throws SQLException {
        return new DbIssueRow(
                rs.getObject("id", UUID.class),
                rs.getObject("workspace_id", UUID.class),
                rs.getInt("number"),
                rs.getString("title"),
                rs.getString("description"),
                rs.getString("status"),
                rs.getString("priority"),
                rs.getString("assignee_type"),
                rs.getObject("assignee_id", UUID.class),
                rs.getString("creator_type"),
                rs.getObject("creator_id", UUID.class),
                rs.getObject("parent_issue_id", UUID.class),
                rs.getObject("project_id", UUID.class),
                rs.getDouble("position"),
                rs.getObject("stage", Integer.class),
                rs.getDate("start_date"),
                rs.getDate("due_date"),
                rs.getTimestamp("created_at"),
                rs.getTimestamp("updated_at"),
                rs.getLong("revision"),
                rs.getTimestamp("last_activity_at"),
                rs.getString("metadata"),
                rs.getString("properties"));
    }

    static PublicCommentResponse readPublicComment(ResultSet rs, int idx) throws SQLException {
        UUID parentId = rs.getObject("parent_id", UUID.class);
        Timestamp deletedAt = rs.getTimestamp("deleted_at");
        return new PublicCommentResponse(
                rs.getObject("id", UUID.class).toString(),
                rs.getString("author_type"),
                rs.getObject("author_id", UUID.class).toString(),
                rs.getString("content"),
                rs.getString("type"),
                parentId == null ? null : parentId.toString(),
                formatRfc3339Utc(rs.getTimestamp("created_at")),
                deletedAt == null ? null : formatRfc3339Utc(deletedAt));
    }
}
