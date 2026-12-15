package ai.multica.server.autopilots;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonRawValue;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Wire DTOs and database row records for autopilot, trigger, run, quota, and webhook delivery endpoints.
 */
public final class AutopilotModels {
    public static final DateTimeFormatter RFC3339 =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss'Z'").withZone(ZoneOffset.UTC);

    private AutopilotModels() {}

    public static String formatTimestamp(Instant instant) {
        return instant == null ? null : RFC3339.format(instant);
    }

    public static Instant readInstant(ResultSet rs, String col) throws SQLException {
        OffsetDateTime odt = rs.getObject(col, OffsetDateTime.class);
        return odt == null ? null : odt.toInstant();
    }

    // =========================================================================
    // Database Row Models
    // =========================================================================

    public record AutopilotRow(
            UUID id,
            UUID workspaceId,
            String title,
            String description,
            UUID projectId,
            String assigneeType,
            UUID assigneeId,
            String status,
            String pauseReason,
            String executionMode,
            String issueTitleTemplate,
            String createdByType,
            UUID createdById,
            Instant lastRunAt,
            Instant createdAt,
            Instant updatedAt) {

        public static AutopilotRow fromResultSet(ResultSet rs) throws SQLException {
            String assigneeType = rs.getString("assignee_type");
            if (assigneeType == null || assigneeType.isEmpty()) {
                assigneeType = "agent";
            }
            return new AutopilotRow(
                    rs.getObject("id", UUID.class),
                    rs.getObject("workspace_id", UUID.class),
                    rs.getString("title"),
                    rs.getString("description"),
                    rs.getObject("project_id", UUID.class),
                    assigneeType,
                    rs.getObject("assignee_id", UUID.class),
                    rs.getString("status"),
                    rs.getString("pause_reason"),
                    rs.getString("execution_mode"),
                    rs.getString("issue_title_template"),
                    rs.getString("created_by_type"),
                    rs.getObject("created_by_id", UUID.class),
                    readInstant(rs, "last_run_at"),
                    readInstant(rs, "created_at"),
                    readInstant(rs, "updated_at"));
        }
    }

    public record AutopilotListRow(
            AutopilotRow autopilot,
            List<String> triggerKinds,
            Instant nextRunAt,
            String lastRunStatus) {}

    public record AutopilotSubscriberRow(
            UUID autopilotId,
            String userType,
            UUID userId,
            Instant createdAt) {

        public static AutopilotSubscriberRow fromResultSet(ResultSet rs) throws SQLException {
            return new AutopilotSubscriberRow(
                    rs.getObject("autopilot_id", UUID.class),
                    rs.getString("user_type"),
                    rs.getObject("user_id", UUID.class),
                    readInstant(rs, "created_at"));
        }
    }

    public record AutopilotCollaboratorRow(
            UUID autopilotId,
            String userType,
            UUID userId,
            UUID grantedBy,
            Instant createdAt) {

        public static AutopilotCollaboratorRow fromResultSet(ResultSet rs) throws SQLException {
            return new AutopilotCollaboratorRow(
                    rs.getObject("autopilot_id", UUID.class),
                    rs.getString("user_type"),
                    rs.getObject("user_id", UUID.class),
                    rs.getObject("granted_by", UUID.class),
                    readInstant(rs, "created_at"));
        }
    }

    public record AutopilotTriggerRow(
            UUID id,
            UUID autopilotId,
            String kind,
            boolean enabled,
            String cronExpression,
            String timezone,
            Instant nextRunAt,
            String webhookToken,
            String label,
            Instant lastFiredAt,
            Instant createdAt,
            Instant updatedAt,
            String provider,
            String signingSecret,
            String eventFiltersJson,
            String publishedByType,
            UUID publishedById,
            String createdByType,
            UUID createdById,
            UUID autopilotWorkspaceId) {

        public static AutopilotTriggerRow fromResultSet(ResultSet rs, boolean hasWorkspaceJoin) throws SQLException {
            return new AutopilotTriggerRow(
                    rs.getObject("id", UUID.class),
                    rs.getObject("autopilot_id", UUID.class),
                    rs.getString("kind"),
                    rs.getBoolean("enabled"),
                    rs.getString("cron_expression"),
                    rs.getString("timezone"),
                    readInstant(rs, "next_run_at"),
                    rs.getString("webhook_token"),
                    rs.getString("label"),
                    readInstant(rs, "last_fired_at"),
                    readInstant(rs, "created_at"),
                    readInstant(rs, "updated_at"),
                    rs.getString("provider"),
                    rs.getString("signing_secret"),
                    rs.getString("event_filters"),
                    rs.getString("published_by_type"),
                    rs.getObject("published_by_id", UUID.class),
                    rs.getString("created_by_type"),
                    rs.getObject("created_by_id", UUID.class),
                    hasWorkspaceJoin ? rs.getObject("autopilot_workspace_id", UUID.class) : null);
        }
    }

    public record AutopilotRunRow(
            UUID id,
            UUID autopilotId,
            UUID triggerId,
            String source,
            String status,
            UUID issueId,
            UUID taskId,
            Instant triggeredAt,
            Instant completedAt,
            String failureReason,
            String triggerPayloadJson,
            String resultJson,
            Instant createdAt,
            UUID squadId,
            Instant plannedAt,
            UUID webhookDeliveryId,
            UUID quotaReservationId,
            String reasonCode,
            String idempotencyKey) {

        public static AutopilotRunRow fromResultSet(ResultSet rs) throws SQLException {
            return new AutopilotRunRow(
                    rs.getObject("id", UUID.class),
                    rs.getObject("autopilot_id", UUID.class),
                    rs.getObject("trigger_id", UUID.class),
                    rs.getString("source"),
                    rs.getString("status"),
                    rs.getObject("issue_id", UUID.class),
                    rs.getObject("task_id", UUID.class),
                    readInstant(rs, "triggered_at"),
                    readInstant(rs, "completed_at"),
                    rs.getString("failure_reason"),
                    rs.getString("trigger_payload"),
                    rs.getString("result"),
                    readInstant(rs, "created_at"),
                    rs.getObject("squad_id", UUID.class),
                    readInstant(rs, "planned_at"),
                    rs.getObject("webhook_delivery_id", UUID.class),
                    rs.getObject("quota_reservation_id", UUID.class),
                    rs.getString("reason_code"),
                    rs.getString("idempotency_key"));
        }
    }

    public record WebhookDeliveryRow(
            UUID id,
            UUID workspaceId,
            UUID autopilotId,
            UUID triggerId,
            String provider,
            String event,
            String dedupeKey,
            String dedupeSource,
            String signatureStatus,
            String status,
            int attemptCount,
            String selectedHeadersJson,
            String contentType,
            byte[] rawBody,
            Integer responseStatus,
            String responseBody,
            UUID autopilotRunId,
            UUID replayedFromDeliveryId,
            String error,
            Instant receivedAt,
            Instant lastAttemptAt,
            Instant createdAt,
            Instant availableAt,
            UUID leaseToken,
            Instant leaseExpiresAt,
            int dispatchAttempts,
            String reasonCode,
            String replayIdempotencyKey) {

        public static WebhookDeliveryRow fromFullResultSet(ResultSet rs) throws SQLException {
            int respStatus = rs.getInt("response_status");
            Integer responseStatus = rs.wasNull() ? null : respStatus;
            return new WebhookDeliveryRow(
                    rs.getObject("id", UUID.class),
                    rs.getObject("workspace_id", UUID.class),
                    rs.getObject("autopilot_id", UUID.class),
                    rs.getObject("trigger_id", UUID.class),
                    rs.getString("provider"),
                    rs.getString("event"),
                    rs.getString("dedupe_key"),
                    rs.getString("dedupe_source"),
                    rs.getString("signature_status"),
                    rs.getString("status"),
                    rs.getInt("attempt_count"),
                    rs.getString("selected_headers"),
                    rs.getString("content_type"),
                    rs.getBytes("raw_body"),
                    responseStatus,
                    rs.getString("response_body"),
                    rs.getObject("autopilot_run_id", UUID.class),
                    rs.getObject("replayed_from_delivery_id", UUID.class),
                    rs.getString("error"),
                    readInstant(rs, "received_at"),
                    readInstant(rs, "last_attempt_at"),
                    readInstant(rs, "created_at"),
                    readInstant(rs, "available_at"),
                    rs.getObject("lease_token", UUID.class),
                    readInstant(rs, "lease_expires_at"),
                    rs.getInt("dispatch_attempts"),
                    rs.getString("reason_code"),
                    rs.getString("replay_idempotency_key"));
        }

        public static WebhookDeliveryRow fromSlimResultSet(ResultSet rs) throws SQLException {
            int respStatus = rs.getInt("response_status");
            Integer responseStatus = rs.wasNull() ? null : respStatus;
            return new WebhookDeliveryRow(
                    rs.getObject("id", UUID.class),
                    rs.getObject("workspace_id", UUID.class),
                    rs.getObject("autopilot_id", UUID.class),
                    rs.getObject("trigger_id", UUID.class),
                    rs.getString("provider"),
                    rs.getString("event"),
                    rs.getString("dedupe_key"),
                    rs.getString("dedupe_source"),
                    rs.getString("signature_status"),
                    rs.getString("status"),
                    rs.getInt("attempt_count"),
                    null,
                    rs.getString("content_type"),
                    null,
                    responseStatus,
                    null,
                    rs.getObject("autopilot_run_id", UUID.class),
                    rs.getObject("replayed_from_delivery_id", UUID.class),
                    rs.getString("error"),
                    readInstant(rs, "received_at"),
                    readInstant(rs, "last_attempt_at"),
                    readInstant(rs, "created_at"),
                    readInstant(rs, "available_at"),
                    null,
                    null,
                    rs.getInt("dispatch_attempts"),
                    rs.getString("reason_code"),
                    rs.getString("replay_idempotency_key"));
        }
    }

    // =========================================================================
    // Webhook Envelope & Event Filter Wire DTOs
    // =========================================================================

    public record WebhookEnvelope(
            @JsonProperty("event") String event,
            @JsonProperty("eventPayload") @JsonRawValue String eventPayload,
            @JsonProperty("request") WebhookRequestMeta request) {}

    public record WebhookRequestMeta(
            @JsonProperty("receivedAt") String receivedAt,
            @JsonProperty("contentType") @JsonInclude(JsonInclude.Include.NON_EMPTY) String contentType) {}

    public record WebhookEventFilter(
            @JsonProperty("event") String event,
            @JsonProperty("actions") @JsonInclude(JsonInclude.Include.NON_EMPTY) List<String> actions,
            @JsonProperty("conditions") @JsonInclude(JsonInclude.Include.NON_EMPTY)
                    List<WebhookPayloadCondition> conditions) {}

    public record WebhookPayloadCondition(
            @JsonProperty("path") String path,
            @JsonProperty("op") String op,
            @JsonProperty("value") @JsonInclude(JsonInclude.Include.NON_NULL) Object value,
            @JsonProperty("values") @JsonInclude(JsonInclude.Include.NON_EMPTY) List<Object> values,
            @JsonProperty("ignore_case") @JsonInclude(JsonInclude.Include.NON_DEFAULT) boolean ignoreCase) {}

    public record WebhookPayloadConditionFailure(
            @JsonProperty("filter_index") int filterIndex,
            @JsonProperty("condition_index") int conditionIndex,
            @JsonProperty("condition") WebhookPayloadCondition condition,
            @JsonProperty("actual_values") List<String> actualValues,
            @JsonProperty("missing") boolean missing,
            @JsonProperty("truncated") boolean truncated) {}

    // =========================================================================
    // API Response Views
    // =========================================================================

    public record AutopilotSubscriberView(
            String userType,
            String userId,
            String createdAt) {

        public static AutopilotSubscriberView fromRow(AutopilotSubscriberRow row) {
            return new AutopilotSubscriberView(
                    row.userType(),
                    row.userId().toString(),
                    formatTimestamp(row.createdAt()));
        }
    }

    public record AutopilotCollaboratorView(
            String userType,
            String userId,
            String grantedBy,
            String createdAt) {

        public static AutopilotCollaboratorView fromRow(AutopilotCollaboratorRow row) {
            return new AutopilotCollaboratorView(
                    row.userType(),
                    row.userId().toString(),
                    row.grantedBy().toString(),
                    formatTimestamp(row.createdAt()));
        }
    }

    public record AutopilotView(
            String id,
            String workspaceId,
            String title,
            String description,
            String projectId,
            String assigneeType,
            String assigneeId,
            String status,
            String pauseReason,
            String executionMode,
            String issueTitleTemplate,
            String createdByType,
            String createdById,
            String lastRunAt,
            String createdAt,
            String updatedAt,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) List<String> triggerKinds,
            @JsonInclude(JsonInclude.Include.NON_NULL) String nextRunAt,
            @JsonInclude(JsonInclude.Include.NON_NULL) String lastRunStatus,
            List<AutopilotSubscriberView> subscribers,
            @JsonInclude(JsonInclude.Include.NON_NULL) Boolean canWrite,
            @JsonInclude(JsonInclude.Include.NON_NULL) Boolean canManageAccess) {

        public static AutopilotView fromRow(
                AutopilotRow row,
                List<AutopilotSubscriberRow> subscribers,
                List<String> triggerKinds,
                Instant nextRunAt,
                String lastRunStatus,
                Boolean canWrite,
                Boolean canManageAccess) {
            List<AutopilotSubscriberView> subViews = subscribers == null
                    ? List.of()
                    : subscribers.stream().map(AutopilotSubscriberView::fromRow).toList();
            String normalizedLastRunStatus = (lastRunStatus == null || lastRunStatus.isEmpty()) ? null : lastRunStatus;
            return new AutopilotView(
                    row.id().toString(),
                    row.workspaceId().toString(),
                    row.title(),
                    row.description(),
                    row.projectId() == null ? null : row.projectId().toString(),
                    row.assigneeType(),
                    row.assigneeId().toString(),
                    row.status(),
                    row.pauseReason(),
                    row.executionMode(),
                    row.issueTitleTemplate(),
                    row.createdByType(),
                    row.createdById().toString(),
                    formatTimestamp(row.lastRunAt()),
                    formatTimestamp(row.createdAt()),
                    formatTimestamp(row.updatedAt()),
                    triggerKinds == null || triggerKinds.isEmpty() ? null : triggerKinds,
                    formatTimestamp(nextRunAt),
                    normalizedLastRunStatus,
                    subViews,
                    canWrite,
                    canManageAccess);
        }
    }

    public record AutopilotTriggerView(
            String id,
            String autopilotId,
            String kind,
            boolean enabled,
            String cronExpression,
            String timezone,
            String nextRunAt,
            String webhookToken,
            String webhookPath,
            String webhookUrl,
            String provider,
            boolean hasSigningSecret,
            String signingSecretHint,
            String label,
            String lastFiredAt,
            String createdAt,
            String updatedAt,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) List<WebhookEventFilter> eventFilters) {

        public static AutopilotTriggerView fromRow(AutopilotTriggerRow row, String publicUrl, ObjectMapper json) {
            String token = row.webhookToken();
            String webhookPath = null;
            String webhookUrl = null;
            String provider = null;
            boolean hasSigningSecret = false;
            String signingSecretHint = null;
            List<WebhookEventFilter> filters = null;

            if ("webhook".equals(row.kind()) && token != null && !token.isEmpty()) {
                webhookPath = "/api/webhooks/autopilots/" + token;
                if (publicUrl != null && !publicUrl.isBlank()) {
                    String trimmed = publicUrl.endsWith("/")
                            ? publicUrl.substring(0, publicUrl.length() - 1)
                            : publicUrl;
                    webhookUrl = trimmed + webhookPath;
                }
                provider = (row.provider() == null || row.provider().isEmpty()) ? "generic" : row.provider();
                if (row.signingSecret() != null && !row.signingSecret().isEmpty()) {
                    hasSigningSecret = true;
                    String s = row.signingSecret();
                    signingSecretHint = s.length() >= 4 ? s.substring(s.length() - 4) : "";
                }
                if (row.eventFiltersJson() != null && !row.eventFiltersJson().isBlank()) {
                    try {
                        filters = json.readerForListOf(WebhookEventFilter.class).readValue(row.eventFiltersJson());
                    } catch (Exception ignored) {
                        filters = null;
                    }
                }
            }

            return new AutopilotTriggerView(
                    row.id().toString(),
                    row.autopilotId().toString(),
                    row.kind(),
                    row.enabled(),
                    row.cronExpression(),
                    row.timezone(),
                    formatTimestamp(row.nextRunAt()),
                    token,
                    webhookPath,
                    webhookUrl,
                    provider,
                    hasSigningSecret,
                    signingSecretHint,
                    row.label(),
                    formatTimestamp(row.lastFiredAt()),
                    formatTimestamp(row.createdAt()),
                    formatTimestamp(row.updatedAt()),
                    filters);
        }

        public AutopilotTriggerView redacted() {
            return new AutopilotTriggerView(
                    id,
                    autopilotId,
                    kind,
                    enabled,
                    cronExpression,
                    timezone,
                    nextRunAt,
                    null,
                    null,
                    null,
                    provider,
                    hasSigningSecret,
                    signingSecretHint,
                    label,
                    lastFiredAt,
                    createdAt,
                    updatedAt,
                    eventFilters);
        }
    }

    public record AutopilotRunView(
            String id,
            String autopilotId,
            String triggerId,
            String source,
            String status,
            String issueId,
            String taskId,
            String triggeredAt,
            String completedAt,
            String failureReason,
            @JsonInclude(JsonInclude.Include.NON_NULL) String reasonCode,
            JsonNode triggerPayload,
            JsonNode result,
            String createdAt) {

        public static AutopilotRunView fromRow(AutopilotRunRow row, boolean includePayload, ObjectMapper json) {
            JsonNode payloadNode = null;
            if (includePayload && row.triggerPayloadJson() != null && !row.triggerPayloadJson().isBlank()) {
                try {
                    payloadNode = json.readTree(row.triggerPayloadJson());
                } catch (Exception ignored) {
                    payloadNode = null;
                }
            }
            JsonNode resultNode = null;
            if (row.resultJson() != null && !row.resultJson().isBlank()) {
                try {
                    resultNode = json.readTree(row.resultJson());
                } catch (Exception ignored) {
                    resultNode = null;
                }
            }
            String rc = (row.reasonCode() == null || row.reasonCode().isEmpty()) ? null : row.reasonCode();
            return new AutopilotRunView(
                    row.id().toString(),
                    row.autopilotId().toString(),
                    row.triggerId() == null ? null : row.triggerId().toString(),
                    row.source(),
                    row.status(),
                    row.issueId() == null ? null : row.issueId().toString(),
                    row.taskId() == null ? null : row.taskId().toString(),
                    formatTimestamp(row.triggeredAt()),
                    formatTimestamp(row.completedAt()),
                    row.failureReason(),
                    rc,
                    payloadNode,
                    resultNode,
                    formatTimestamp(row.createdAt()));
        }

        public AutopilotRunView withReasonCode(String overrideCode) {
            if (overrideCode == null || overrideCode.isEmpty()) {
                return this;
            }
            return new AutopilotRunView(
                    id,
                    autopilotId,
                    triggerId,
                    source,
                    status,
                    issueId,
                    taskId,
                    triggeredAt,
                    completedAt,
                    failureReason,
                    overrideCode,
                    triggerPayload,
                    result,
                    createdAt);
        }
    }

    public record AutopilotQuotaUsageView(
            String action,
            Long used,
            Long reserved,
            Long total,
            Long limit,
            Boolean reached,
            String periodStart,
            String periodEnd,
            String resetAt,
            Map<String, Long> blockedCounts) {

        public static AutopilotQuotaUsageView off() {
            return new AutopilotQuotaUsageView("off", null, null, null, null, null, null, null, null, null);
        }
    }

    public record WebhookDeliveryView(
            @JsonInclude(JsonInclude.Include.NON_NULL) WebhookPayloadConditionFailure payloadConditionFailure,
            String id,
            String workspaceId,
            String autopilotId,
            String triggerId,
            String provider,
            String event,
            String dedupeKey,
            String dedupeSource,
            String signatureStatus,
            String status,
            int attemptCount,
            int dispatchAttempts,
            String availableAt,
            String contentType,
            Integer responseStatus,
            String autopilotRunId,
            String replayedFromDeliveryId,
            String error,
            String reasonCode,
            String replayIdempotencyKey,
            String receivedAt,
            String lastAttemptAt,
            String createdAt,
            @JsonInclude(JsonInclude.Include.NON_NULL) JsonNode selectedHeaders,
            @JsonInclude(JsonInclude.Include.NON_NULL) String rawBody,
            @JsonInclude(JsonInclude.Include.NON_NULL) String responseBody) {

        public static WebhookDeliveryView fromRow(WebhookDeliveryRow row, boolean detail, ObjectMapper json) {
            WebhookPayloadConditionFailure failure = null;
            String errText = row.error();
            if ("payload_filtered".equals(row.reasonCode()) && errText != null && !errText.isBlank()) {
                try {
                    WebhookPayloadConditionFailure parsed =
                            json.readValue(errText, WebhookPayloadConditionFailure.class);
                    if (parsed != null
                            && parsed.condition() != null
                            && parsed.condition().path() != null
                            && !parsed.condition().path().isEmpty()) {
                        failure = parsed;
                        errText = "payload_filtered: " + parsed.condition().path();
                    }
                } catch (Exception ignored) {
                    // Keep original error string if not a JSON condition failure snapshot.
                }
            }

            JsonNode selectedHeadersNode = null;
            String rawBodyStr = null;
            String responseBodyStr = null;
            if (detail) {
                if (row.selectedHeadersJson() != null && !row.selectedHeadersJson().isBlank()) {
                    try {
                        selectedHeadersNode = json.readTree(row.selectedHeadersJson());
                    } catch (Exception ignored) {
                        selectedHeadersNode = null;
                    }
                }
                if (row.rawBody() != null && row.rawBody().length > 0) {
                    rawBodyStr = new String(row.rawBody(), java.nio.charset.StandardCharsets.UTF_8);
                }
                responseBodyStr = row.responseBody();
            }

            return new WebhookDeliveryView(
                    failure,
                    row.id().toString(),
                    row.workspaceId().toString(),
                    row.autopilotId().toString(),
                    row.triggerId().toString(),
                    row.provider(),
                    row.event(),
                    row.dedupeKey(),
                    row.dedupeSource(),
                    row.signatureStatus(),
                    row.status(),
                    row.attemptCount(),
                    row.dispatchAttempts(),
                    formatTimestamp(row.availableAt()),
                    row.contentType(),
                    row.responseStatus(),
                    row.autopilotRunId() == null ? null : row.autopilotRunId().toString(),
                    row.replayedFromDeliveryId() == null ? null : row.replayedFromDeliveryId().toString(),
                    errText,
                    row.reasonCode(),
                    row.replayIdempotencyKey(),
                    formatTimestamp(row.receivedAt()),
                    formatTimestamp(row.lastAttemptAt()),
                    formatTimestamp(row.createdAt()),
                    selectedHeadersNode,
                    rawBodyStr,
                    responseBodyStr);
        }
    }
}
