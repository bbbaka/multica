package ai.multica.server.workspaces;

import ai.multica.server.auth.Authentication;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.workspaces.WorkspaceModels.HttpFailure;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import jakarta.servlet.http.HttpServletRequest;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Implements {@code POST /api/feedback} (64 KiB cap, 10/hour per-user DB rate limit) and
 * {@code POST /api/client-usage} (strict 16 KiB JSON, desktop runtime probe validation, daily upsert).
 */
@Service
class FeedbackAndUsageService {
    static final int FEEDBACK_BODY_LIMIT = 64 * 1024;
    private static final int FEEDBACK_MAX_MESSAGE_BYTES = 10_000;
    private static final long FEEDBACK_HOURLY_RATE_LIMIT = 10L;
    private static final String DESKTOP_ROUTE_ERROR_KIND = "desktop_route_error";

    static final int CLIENT_USAGE_BODY_LIMIT = 16 * 1024;
    private static final Pattern PROVIDER_NAME_PATTERN = Pattern.compile("^[a-z0-9][a-z0-9_-]{0,63}$");
    private static final Pattern CLIENT_VERSION_PATTERN = Pattern.compile("^[\\x20-\\x7e]{1,64}$");

    private static final ObjectMapper STRICT_CLIENT_USAGE_JSON = new ObjectMapper()
            .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
            .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES);

    private static final SqlcQueries FEEDBACK_SQL = SqlcQueries.load("feedback.sql");
    private static final SqlcQueries USAGE_SQL = SqlcQueries.load("client_usage.sql");
    private static final SqlcQueries MEMBER_SQL = SqlcQueries.load("member.sql");
    private static final SqlcQueries WS_SQL = SqlcQueries.load("workspace.sql");

    private static final String COUNT_RECENT_FEEDBACK =
            FEEDBACK_SQL.statement("CountRecentFeedbackByUser", "user_id");
    private static final String CREATE_FEEDBACK =
            FEEDBACK_SQL.statement("CreateFeedback", "user_id", "message", "metadata");

    private static final String UPSERT_CLIENT_USAGE = USAGE_SQL.statement("UpsertClientUsageDaily");
    private static final String LOCK_WORKSPACE_FOR_USAGE =
            WS_SQL.statement("LockWorkspaceForChatSessionCreate", "id");
    private static final String GET_MEMBER_BY_USER_AND_WS =
            MEMBER_SQL.statement("GetMemberByUserAndWorkspace", "user_id", "workspace_id");

    record FeedbackErrorContext(String name, String message, String stack) {}

    record FeedbackContext(String kind, String trigger, FeedbackErrorContext error) {}

    record CreateFeedbackRequest(
            String message,
            String url,
            String kind,
            String workspaceId,
            FeedbackContext context) {}

    record FeedbackResponse(String id, String createdAt) {}

    record ClientUsageRuntimeProbe(
            @JsonProperty("probe_result") String probeResult,
            @JsonProperty("runtime_count") Integer runtimeCount,
            @JsonProperty("provider_summary") Map<String, Integer> providerSummary,
            @JsonProperty("online_count") Integer onlineCount,
            @JsonProperty("offline_count") Integer offlineCount) {}

    record ClientUsageRequest(
            @JsonProperty("install_id") String installId,
            @JsonProperty("runtime") ClientUsageRuntimeProbe runtime) {}

    private record ValidatedProbe(
            boolean hasProbe,
            String probeResult,
            Integer runtimeCount,
            String providerSummaryJson,
            Integer onlineCount,
            Integer offlineCount) {}

    private final JdbcClient jdbc;
    private final TransactionTemplate transactions;
    private final ObjectMapper json;

    FeedbackAndUsageService(JdbcClient jdbc, TransactionTemplate transactions, ObjectMapper json) {
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.json = json;
    }

    // =========================================================================
    // Route 28: POST /api/feedback
    // =========================================================================

    FeedbackResponse createFeedback(UUID userId, HttpServletRequest request, CreateFeedbackRequest req) {
        String message = req.message() == null ? "" : req.message().strip();
        if (message.isEmpty()) {
            throw HttpFailure.error(400, "message is required");
        }
        if (message.getBytes(StandardCharsets.UTF_8).length > FEEDBACK_MAX_MESSAGE_BYTES) {
            throw HttpFailure.error(400, "message too long");
        }
        if (!isValidFeedbackContext(req.context())) {
            throw HttpFailure.error(400, "invalid feedback context");
        }

        UUID workspaceId = null;
        if (req.workspaceId() != null && !req.workspaceId().isEmpty()) {
            workspaceId = WorkspaceModels.parseUuidOrBadRequest(req.workspaceId(), "workspace_id");
        }

        long recentCount = jdbc.sql(COUNT_RECENT_FEEDBACK)
                .param("user_id", userId)
                .query(Long.class)
                .single();
        if (recentCount >= FEEDBACK_HOURLY_RATE_LIMIT) {
            throw HttpFailure.error(429, "too many feedback submissions, please try again later");
        }

        Map<String, Object> metadata = new LinkedHashMap<>();
        metadata.put("url", req.url() == null ? "" : req.url());
        metadata.put("platform", headerOrEmpty(request, "X-Client-Platform"));
        metadata.put("version", headerOrEmpty(request, "X-Client-Version"));
        metadata.put("os", headerOrEmpty(request, "X-Client-OS"));
        metadata.put("user_agent", headerOrEmpty(request, "User-Agent"));
        if (req.context() != null) {
            metadata.put("context", req.context());
        }
        String metadataJson;
        try {
            metadataJson = json.writeValueAsString(metadata);
        } catch (Exception e) {
            metadataJson = "{}";
        }

        return jdbc.sql(CREATE_FEEDBACK)
                .param("user_id", userId)
                .param("workspace_id", workspaceId, Types.OTHER)
                .param("message", message)
                .param("metadata", metadataJson, Types.OTHER)
                .query((rs, row) -> new FeedbackResponse(
                        rs.getObject("id", UUID.class).toString(),
                        WorkspaceModels.iso(rs.getTimestamp("created_at"))))
                .single();
    }

    private static boolean isValidFeedbackContext(FeedbackContext ctx) {
        if (ctx == null) {
            return true;
        }
        return DESKTOP_ROUTE_ERROR_KIND.equals(ctx.kind())
                && ctx.trigger() != null
                && !ctx.trigger().isBlank()
                && ctx.error() != null
                && ctx.error().name() != null
                && !ctx.error().name().isBlank()
                && ctx.error().message() != null
                && !ctx.error().message().isBlank();
    }

    // =========================================================================
    // Route 29: POST /api/client-usage
    // =========================================================================

    void upsertClientUsage(UUID userId, HttpServletRequest request) {
        byte[] rawBody = readBoundedBytes(request, CLIENT_USAGE_BODY_LIMIT);
        if (rawBody.length == 0) {
            throw HttpFailure.error(400, "invalid request body");
        }

        ClientUsageRequest req;
        try (JsonParser parser = STRICT_CLIENT_USAGE_JSON.createParser(rawBody)) {
            req = STRICT_CLIENT_USAGE_JSON.readValue(parser, ClientUsageRequest.class);
            if (req == null || parser.nextToken() != null) {
                throw HttpFailure.error(400, "invalid request body");
            }
        } catch (IOException e) {
            throw HttpFailure.error(400, "invalid request body");
        }

        String rawInstallId = req.installId() == null ? "" : req.installId().strip();
        UUID installId = WorkspaceModels.parseUuidOrBadRequest(rawInstallId, "install_id");

        String clientType = headerOrEmpty(request, "X-Client-Platform").strip().toLowerCase(Locale.ROOT);
        if (!"web".equals(clientType) && !"desktop".equals(clientType)) {
            throw HttpFailure.error(400, "client platform must be web or desktop");
        }

        String clientVersion = headerOrEmpty(request, "X-Client-Version").strip();
        if (clientVersion.isEmpty()) {
            clientVersion = "unknown";
        }
        if (!CLIENT_VERSION_PATTERN.matcher(clientVersion).matches()) {
            throw HttpFailure.error(400, "invalid client version");
        }

        String clientOs = normalizeClientOs(headerOrEmpty(request, "X-Client-OS"));

        ValidatedProbe probe = new ValidatedProbe(false, null, null, null, null, null);
        if (req.runtime() != null) {
            if (!"desktop".equals(clientType)) {
                throw HttpFailure.error(400, "runtime data is only accepted from desktop");
            }
            probe = validateRuntimeProbe(req.runtime());
        }

        String rawWorkspace = resolveOptionalWorkspaceId(request);
        if (rawWorkspace.isEmpty()) {
            executeClientUsageUpsert(userId, clientType, installId, null, clientVersion, clientOs, probe);
            return;
        }

        UUID workspaceId = WorkspaceModels.parseUuidOrBadRequest(rawWorkspace, "workspace id");
        final String finalVersion = clientVersion;
        final ValidatedProbe finalProbe = probe;
        transactions.executeWithoutResult(tx -> {
            UUID lockedWs = jdbc.sql(LOCK_WORKSPACE_FOR_USAGE)
                    .param("id", workspaceId)
                    .query(UUID.class)
                    .optional()
                    .orElse(null);
            if (lockedWs == null) {
                throw HttpFailure.error(403, "workspace not found");
            }
            boolean isMember = jdbc.sql(GET_MEMBER_BY_USER_AND_WS)
                    .param("user_id", userId)
                    .param("workspace_id", workspaceId)
                    .query((rs, row) -> true)
                    .optional()
                    .isPresent();
            if (!isMember) {
                throw HttpFailure.error(403, "workspace not found");
            }
            executeClientUsageUpsert(userId, clientType, installId, workspaceId, finalVersion, clientOs, finalProbe);
        });
    }

    private void executeClientUsageUpsert(
            UUID userId,
            String clientType,
            UUID installId,
            UUID workspaceId,
            String clientVersion,
            String clientOs,
            ValidatedProbe probe) {
        jdbc.sql(UPSERT_CLIENT_USAGE)
                .param("user_id", userId)
                .param("client_type", clientType)
                .param("install_id", installId)
                .param("workspace_id", workspaceId, Types.OTHER)
                .param("client_version", clientVersion)
                .param("os", clientOs)
                .param("has_runtime_probe", probe.hasProbe())
                .param("probe_result", probe.probeResult(), Types.VARCHAR)
                .param("runtime_count", probe.runtimeCount(), Types.INTEGER)
                .param("provider_summary", probe.providerSummaryJson(), Types.OTHER)
                .param("online_count", probe.onlineCount(), Types.INTEGER)
                .param("offline_count", probe.offlineCount(), Types.INTEGER)
                .query((rs, row) -> true)
                .single();
    }

    private ValidatedProbe validateRuntimeProbe(ClientUsageRuntimeProbe probe) {
        String result = probe.probeResult() == null ? "" : probe.probeResult().strip().toLowerCase(Locale.ROOT);
        if (!"success".equals(result) && !"error".equals(result)) {
            throw HttpFailure.error(400, "runtime probe_result must be success or error");
        }
        if ("error".equals(result)) {
            if (probe.runtimeCount() != null
                    || probe.providerSummary() != null
                    || probe.onlineCount() != null
                    || probe.offlineCount() != null) {
                throw HttpFailure.error(400, "failed runtime probes must not include counts");
            }
            return new ValidatedProbe(true, "error", null, null, null, null);
        }

        if (probe.runtimeCount() == null
                || probe.providerSummary() == null
                || probe.onlineCount() == null
                || probe.offlineCount() == null) {
            throw HttpFailure.error(400, "successful runtime probes require all counts");
        }
        int rtCount = probe.runtimeCount();
        int onCount = probe.onlineCount();
        int offCount = probe.offlineCount();
        if (rtCount < 0 || rtCount > 1000 || onCount < 0 || offCount < 0 || onCount + offCount != rtCount) {
            throw HttpFailure.error(400, "invalid runtime counts");
        }
        if (probe.providerSummary().size() > 32) {
            throw HttpFailure.error(400, "too many runtime providers");
        }
        long providerTotal = 0L;
        for (Map.Entry<String, Integer> entry : probe.providerSummary().entrySet()) {
            String provider = entry.getKey();
            Integer count = entry.getValue();
            if (provider == null
                    || !PROVIDER_NAME_PATTERN.matcher(provider).matches()
                    || count == null
                    || count < 0
                    || count > 1000) {
                throw HttpFailure.error(400, "invalid runtime provider summary");
            }
            providerTotal += count.longValue();
        }
        if (providerTotal != rtCount) {
            throw HttpFailure.error(400, "runtime provider counts do not match runtime_count");
        }
        String summaryJson;
        try {
            summaryJson = json.writeValueAsString(probe.providerSummary());
        } catch (Exception e) {
            throw HttpFailure.error(400, "invalid runtime provider summary");
        }
        return new ValidatedProbe(true, "success", rtCount, summaryJson, onCount, offCount);
    }

    private static String resolveOptionalWorkspaceId(HttpServletRequest request) {
        UUID patWs = (UUID) request.getAttribute(Authentication.WORKSPACE);
        String headerWs = headerOrEmpty(request, "X-Workspace-ID").strip();
        String queryWs = request.getParameter("workspace_id") == null
                ? ""
                : request.getParameter("workspace_id").strip();
        String chosen = !headerWs.isEmpty() ? headerWs : queryWs;
        if (patWs != null) {
            if (!chosen.isEmpty() && !patWs.toString().equalsIgnoreCase(chosen)) {
                throw HttpFailure.error(403, "workspace not found");
            }
            return patWs.toString();
        }
        return chosen;
    }

    private static String normalizeClientOs(String raw) {
        if (raw == null) {
            return "unknown";
        }
        return switch (raw.strip().toLowerCase(Locale.ROOT)) {
            case "macos", "windows", "linux", "ios", "android", "chromeos" ->
                    raw.strip().toLowerCase(Locale.ROOT);
            default -> "unknown";
        };
    }

    private static byte[] readBoundedBytes(HttpServletRequest request, int maxBytes) {
        long contentLength = request.getContentLengthLong();
        if (contentLength > maxBytes) {
            throw HttpFailure.error(400, "invalid request body");
        }
        try {
            InputStream in = request.getInputStream();
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            byte[] buf = new byte[4096];
            int total = 0;
            int n;
            while ((n = in.read(buf)) != -1) {
                total += n;
                if (total > maxBytes) {
                    throw HttpFailure.error(400, "invalid request body");
                }
                out.write(buf, 0, n);
            }
            return out.toByteArray();
        } catch (IOException e) {
            throw HttpFailure.error(400, "invalid request body");
        }
    }

    private static String headerOrEmpty(HttpServletRequest request, String name) {
        String val = request.getHeader(name);
        return val == null ? "" : val;
    }
}
