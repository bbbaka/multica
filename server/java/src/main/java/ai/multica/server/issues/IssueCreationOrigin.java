package ai.multica.server.issues;

import ai.multica.server.issues.IssueActorSupport.Actor;
import ai.multica.server.reads.SqlcQueries;
import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;

/** Resolves persisted provenance from the authenticated creator and the originating task. */
record IssueCreationOrigin(String type, UUID id) {
    private static final SqlcQueries SOURCE = SqlcQueries.load("source_context.sql");
    private static final String RESOLVE_REQUESTER = SqlcQueries.load("issue.sql").statement("ResolveIssueRequester");
    private static final String PENDING = SOURCE.statement("GetPendingIssueSourceContextByOriginTask");
    private static final String ATTACH = SOURCE.statement("AttachIssueSourceContext");

    static IssueCreationOrigin resolve(Actor actor, String type, String rawId) {
        if (type == null && rawId == null) {
            return "agent".equals(actor.type()) && actor.sourceTaskId() != null
                    ? new IssueCreationOrigin("agent_create", actor.sourceTaskId())
                    : new IssueCreationOrigin(null, null);
        }
        if (type == null || rawId == null) {
            throw IssueApiException.badRequest("origin_type and origin_id must be provided together");
        }
        if (!"quick_create".equals(type)) {
            throw IssueApiException.badRequest("unsupported origin_type");
        }
        return new IssueCreationOrigin(type, IssueJsonSupport.parseUuidOrBadRequest(rawId, "origin_id"));
    }

    UUID requester(JdbcClient jdbc, Actor actor) {
        if (id == null || !"agent".equals(actor.type())) return null;
        return jdbc.sql(RESOLVE_REQUESTER)
                .param("origin_id", id)
                .param("creator_id", actor.id())
                .param("workspace_id", actor.workspaceId())
                .param("origin_type", type)
                .query(UUID.class).optional().orElse(null);
    }

    void attach(JdbcClient jdbc, Actor actor, UUID issueId, List<UUID> attachments) {
        if (!"quick_create".equals(type)) return;
        if (!"agent".equals(actor.type())) throw invalidOrigin();

        record Source(String contextId, String requester, UUID originator) {}
        var source = jdbc.sql("""
                SELECT q.context->>'source_context_id' AS capture, q.context->>'requester_id' AS requester,
                       q.originator_user_id
                FROM agent_task_queue q JOIN agent a ON a.id = q.agent_id
                WHERE q.id = :task AND a.workspace_id = :workspace AND q.agent_id = :creator
                  AND q.context->>'type' = 'quick_create' AND q.context->>'workspace_id' = :workspace_text
                """)
                .param("task", id).param("workspace", actor.workspaceId())
                .param("creator", actor.id()).param("workspace_text", actor.workspaceId().toString())
                .query((rs, n) -> new Source(rs.getString("capture"), rs.getString("requester"),
                        rs.getObject("originator_user_id", UUID.class)))
                .optional().orElseThrow(IssueCreationOrigin::invalidOrigin);
        if (source.contextId() != null && !source.contextId().isEmpty()) {
            if (source.originator() == null || !source.originator().toString().equals(source.requester())) {
                throw invalidOrigin();
            }
            record Capture(UUID id, UUID owner) {}
            var capture = jdbc.sql(PENDING)
                    .param("workspace_id", actor.workspaceId()).param("origin_task_id", id)
                    .query((rs, n) -> new Capture(rs.getObject("id", UUID.class),
                            rs.getObject("captured_by_user_id", UUID.class)))
                    .optional().orElseThrow(IssueCreationOrigin::invalidOrigin);
            if (!capture.id().toString().equals(source.contextId()) || !capture.owner().equals(source.originator())) {
                throw invalidOrigin();
            }
            jdbc.sql(ATTACH)
                    .param("workspace_id", actor.workspaceId()).param("origin_task_id", id)
                    .param("id", capture.id()).param("issue_id", issueId)
                    .query((rs, n) -> rs.getObject("id", UUID.class))
                    .optional().orElseThrow(IssueCreationOrigin::invalidOrigin);
        }
        if (!attachments.isEmpty()) {
            // The member uploaded these before the task existed. Only bind files passed to this task.
            jdbc.sql("""
                    UPDATE attachment f SET issue_id = :issue FROM agent_task_queue q
                    WHERE q.id = :task AND f.workspace_id = :workspace AND f.id = ANY(:ids)
                      AND f.issue_id IS NULL AND f.comment_id IS NULL AND f.chat_message_id IS NULL
                      AND f.source_context_id IS NULL AND jsonb_exists(q.context->'attachment_ids', f.id::text)
                    """)
                    .param("issue", issueId).param("task", id).param("workspace", actor.workspaceId())
                    .param("ids", new SqlArrayValue("uuid", attachments.toArray())).update();
        }
    }

    private static IssueApiException invalidOrigin() {
        return IssueApiException.internal("failed to create issue");
    }
}
