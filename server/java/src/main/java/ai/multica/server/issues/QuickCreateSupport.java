package ai.multica.server.issues;

import ai.multica.server.reads.ReadContext;
import ai.multica.server.tasks.AgentRuntimeReadiness;
import ai.multica.server.tasks.DaemonCliVersion;
import jakarta.servlet.http.HttpServletRequest;
import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;

/** Quick creation needs an immediately usable runtime, including for captured comment threads. */
@Service
final class QuickCreateSupport {
    private final JdbcClient jdbc;
    private final IssueActorSupport actors;
    private final AgentRuntimeReadiness readiness;

    QuickCreateSupport(JdbcClient jdbc, IssueActorSupport actors, AgentRuntimeReadiness readiness) {
        this.jdbc = jdbc;
        this.actors = actors;
        this.readiness = readiness;
    }

    record Target(UUID ownerId, UUID runtimeId, String provider, String version, boolean supportsCapture) {
        private boolean cloud() {
            return "qoder_cloud".equals(provider);
        }

        void requireVersion(String minimum) {
            if (!cloud() && !DaemonCliVersion.atLeast(version, minimum)) {
                throw new IssueApiException(422, Map.of("code", "daemon_version_unsupported",
                        "current_version", version, "min_version", minimum, "runtime_id", runtimeId));
            }
        }

        void requireCapture() {
            if (!supportsCapture) {
                throw IssueApiException.unprocessable("source_context_quick_create_unsupported",
                        "selected agent runtime must be updated before using captured context");
            }
        }

        void requireAttachments(List<String> attachments) {
            if (cloud() && attachments != null && !attachments.isEmpty()) {
                throw new IssueApiException(422, Map.of("code", "agent_unavailable", "reason",
                        "Qoder Cloud Agents cannot read attachments; remove them or pick another agent"));
            }
        }
    }

    Target requireTarget(HttpServletRequest request, ReadContext ctx, UUID agentId) {
        Target target = jdbc.sql("""
                SELECT a.owner_id, a.runtime_id, a.archived_at, r.provider,
                       CASE WHEN jsonb_typeof(r.metadata->'cli_version') = 'string'
                            THEN r.metadata->>'cli_version' ELSE '' END AS version,
                       r.metadata->'capabilities' @> '["source_context_quick_create_v1"]'::jsonb AS capture
                FROM agent a
                LEFT JOIN agent_runtime r ON r.id = a.runtime_id AND r.workspace_id = a.workspace_id
                WHERE a.id = ? AND a.workspace_id = ? AND a.kind = 'user'
                """)
                .params(agentId, ctx.workspaceId())
                .query((rs, i) -> {
                    if (rs.getTimestamp("archived_at") != null) {
                        throw IssueApiException.badRequest("cannot assign to archived agent");
                    }
                    return new Target(rs.getObject("owner_id", UUID.class), rs.getObject("runtime_id", UUID.class),
                            rs.getString("provider"), rs.getString("version"), rs.getBoolean("capture"));
                })
                .optional()
                .orElseThrow(() -> IssueApiException.badRequest(
                        "assignee_id does not refer to an agent of this workspace"));
        if (!actors.canInvokeAgent(request, ctx, agentId)) {
            throw IssueApiException.forbidden("you do not have permission to assign work to this agent");
        }
        var verdict = readiness.evaluate(ctx.workspaceId(), target.ownerId(), target.runtimeId());
        if (verdict.availability() != AgentRuntimeReadiness.Availability.READY) {
            throw new IssueApiException(422, Map.of("code", "agent_unavailable",
                    "reason", verdict.detail(), "reason_code", verdict.reasonCode()));
        }
        target.requireVersion(DaemonCliVersion.QUICK_CREATE);
        return target;
    }

    static String dueDate(String input, boolean capture) {
        if (input == null || input.isBlank()) return "";
        String value = input.strip();
        try {
            if (value.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}")) {
                return LocalDate.parse(value).toString();
            }
            if (value.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}([.,][0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})")) {
                var utc = OffsetDateTime.parse(value.replace(',', '.')).withOffsetSameInstant(ZoneOffset.UTC);
                if (LocalTime.MIDNIGHT.equals(utc.toLocalTime())) {
                    return utc.toLocalDate().toString();
                }
            }
        } catch (DateTimeException ignored) {
            // The two endpoints have distinct validation envelopes.
        }
        throw capture ? IssueApiException.badRequest("invalid_request", "invalid due_date")
                : IssueApiException.badRequest("invalid due_date format, expected YYYY-MM-DD");
    }

    List<UUID> visibleAttachments(ReadContext ctx, List<String> rawIds) {
        if (rawIds == null || rawIds.isEmpty()) return List.of();
        List<UUID> ids = rawIds.stream().map(id -> IssueJsonSupport.parseUuidOrBadRequest(id, "attachment_ids")).toList();
        if (ctx.hiddenProjectIds().isEmpty()) return ids;
        Set<UUID> hidden = jdbc.sql("""
                SELECT a.id
                FROM attachment a
                LEFT JOIN comment c ON c.id = a.comment_id AND c.workspace_id = a.workspace_id
                JOIN issue i ON i.id = COALESCE(a.issue_id, c.issue_id) AND i.workspace_id = a.workspace_id
                WHERE a.workspace_id = ? AND a.id = ANY(?) AND i.project_id = ANY(?)
                """)
                .params(ctx.workspaceId(), new SqlArrayValue("uuid", ids.toArray()),
                        new SqlArrayValue("uuid", ctx.hiddenProjectIds().toArray()))
                .query(UUID.class).set();
        return ids.stream().filter(id -> !hidden.contains(id)).toList();
    }
}
