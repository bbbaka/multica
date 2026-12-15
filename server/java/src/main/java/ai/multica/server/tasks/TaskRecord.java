package ai.multica.server.tasks;

import java.sql.Array;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

/** Immutable projection of an {@code agent_task_queue} row. */
public record TaskRecord(
        UUID id,
        UUID agentId,
        UUID runtimeId,
        UUID issueId,
        UUID chatSessionId,
        UUID autopilotRunId,
        UUID docId,
        UUID docThreadId,
        UUID docCommentId,
        String status,
        int priority,
        UUID triggerCommentId,
        UUID commentThreadId,
        List<UUID> coalescedCommentIds,
        List<UUID> deliveredCommentIds,
        String triggerSummary,
        String contextJson,
        String resultJson,
        String error,
        String failureReason,
        String sessionId,
        String workDir,
        String durableWorkDir,
        String branchName,
        int attempt,
        int maxAttempts,
        UUID parentTaskId,
        boolean forceFreshSession,
        boolean isLeaderTask,
        String handoffNote,
        UUID squadId,
        UUID usageSquadId,
        UUID initiatorUserId,
        UUID originatorUserId,
        UUID accountableUserId,
        String originatorSource,
        UUID delegatedFromTaskId,
        UUID ruleVersionId,
        UUID rerunOfTaskId,
        UUID retryOfTaskId,
        String triggerEvidenceKind,
        UUID triggerEvidenceRefId,
        String runtimeMcpOverlay,
        String runtimeConnectedApps,
        String workflowStep,
        Instant fireAt,
        Instant createdAt,
        Instant dispatchedAt,
        Instant startedAt,
        Instant completedAt,
        String cancelledByType,
        UUID cancelledById,
        String cancelledByName,
        UUID chatInputTaskId,
        Long channelContextRevision,
        UUID regenerateQuickActionsFor,
        UUID escalationForTaskId,
        Instant chatFinalizeDeferredAt) {

    public static TaskRecord fromResultSet(ResultSet rs) throws SQLException {
        return new TaskRecord(
                rs.getObject("id", UUID.class),
                rs.getObject("agent_id", UUID.class),
                rs.getObject("runtime_id", UUID.class),
                rs.getObject("issue_id", UUID.class),
                rs.getObject("chat_session_id", UUID.class),
                rs.getObject("autopilot_run_id", UUID.class),
                rs.getObject("doc_id", UUID.class),
                rs.getObject("doc_thread_id", UUID.class),
                rs.getObject("doc_comment_id", UUID.class),
                rs.getString("status"),
                rs.getInt("priority"),
                rs.getObject("trigger_comment_id", UUID.class),
                rs.getObject("comment_thread_id", UUID.class),
                uuidList(rs.getArray("coalesced_comment_ids")),
                uuidList(rs.getArray("delivered_comment_ids")),
                rs.getString("trigger_summary"),
                rs.getString("context"),
                rs.getString("result"),
                rs.getString("error"),
                rs.getString("failure_reason"),
                rs.getString("session_id"),
                rs.getString("work_dir"),
                rs.getString("durable_work_dir"),
                rs.getString("branch_name"),
                rs.getInt("attempt"),
                rs.getInt("max_attempts"),
                rs.getObject("parent_task_id", UUID.class),
                rs.getBoolean("force_fresh_session"),
                rs.getBoolean("is_leader_task"),
                rs.getString("handoff_note"),
                rs.getObject("squad_id", UUID.class),
                rs.getObject("usage_squad_id", UUID.class),
                rs.getObject("initiator_user_id", UUID.class),
                rs.getObject("originator_user_id", UUID.class),
                rs.getObject("accountable_user_id", UUID.class),
                rs.getString("originator_source"),
                rs.getObject("delegated_from_task_id", UUID.class),
                rs.getObject("rule_version_id", UUID.class),
                rs.getObject("rerun_of_task_id", UUID.class),
                rs.getObject("retry_of_task_id", UUID.class),
                rs.getString("trigger_evidence_kind"),
                rs.getObject("trigger_evidence_ref_id", UUID.class),
                rs.getString("runtime_mcp_overlay"),
                rs.getString("runtime_connected_apps"),
                rs.getString("workflow_step"),
                toInstant(rs.getTimestamp("fire_at")),
                toInstant(rs.getTimestamp("created_at")),
                toInstant(rs.getTimestamp("dispatched_at")),
                toInstant(rs.getTimestamp("started_at")),
                toInstant(rs.getTimestamp("completed_at")),
                rs.getString("cancelled_by_type"),
                rs.getObject("cancelled_by_id", UUID.class),
                rs.getString("cancelled_by_name"),
                rs.getObject("chat_input_task_id", UUID.class),
                rs.getObject("channel_context_revision", Long.class),
                rs.getObject("regenerate_quick_actions_for", UUID.class),
                rs.getObject("escalation_for_task_id", UUID.class),
                toInstant(rs.getTimestamp("chat_finalize_deferred_at")));
    }

    private static Instant toInstant(Timestamp ts) {
        return ts == null ? null : ts.toInstant();
    }

    private static List<UUID> uuidList(Array sqlArray) throws SQLException {
        if (sqlArray == null) {
            return List.of();
        }
        Object raw = sqlArray.getArray();
        if (!(raw instanceof Object[] items) || items.length == 0) {
            return List.of();
        }
        List<UUID> out = new ArrayList<>(items.length);
        for (Object item : items) {
            if (item instanceof UUID u) {
                out.add(u);
            } else if (item != null) {
                out.add(UUID.fromString(item.toString()));
            }
        }
        return Collections.unmodifiableList(out);
    }
}
