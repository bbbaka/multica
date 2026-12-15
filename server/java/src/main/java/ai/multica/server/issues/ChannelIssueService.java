package ai.multica.server.issues;

import ai.multica.server.UuidV7;
import ai.multica.server.ops.BusinessEvent;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WakeupWrite;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.tasks.IssueTaskEnqueueRequest;
import ai.multica.server.tasks.RunOrigin;
import ai.multica.server.tasks.RuntimeOverlaySealer.SealedOverlay;
import ai.multica.server.tasks.RuntimeOverlaySealer;
import ai.multica.server.tasks.TaskQueueService;
import ai.multica.server.tasks.TaskWakeupBroadcaster;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Types;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/** The channel /issue command always assigns the installed agent and retains the originating chat. */
@Service
public class ChannelIssueService {
    private static final String REVISION = SqlcQueries.load("issue_description_collab.sql")
            .statement("InsertIssueDescriptionRevision");
    private static final String QUICK_CREATE = SqlcQueries.load("agent.sql").statement("CreateQuickCreateTask");
    private final JdbcClient jdbc;
    private final SourceContextService sources;
    private final IssueDomainProjection projection;
    private final ApplicationEventPublisher events;
    private final TaskQueueService tasks;
    private final ObjectProvider<RuntimeOverlaySealer> overlays;
    private final TaskWakeupBroadcaster wakeups;
    private final ObjectMapper json;

    ChannelIssueService(JdbcClient jdbc, SourceContextService sources, IssueDomainProjection projection,
            ApplicationEventPublisher events, TaskQueueService tasks, ObjectProvider<RuntimeOverlaySealer> overlays,
            TaskWakeupBroadcaster wakeups, ObjectMapper json) {
        this.jdbc = jdbc;
        this.sources = sources;
        this.projection = projection;
        this.events = events;
        this.tasks = tasks;
        this.overlays = overlays;
        this.wakeups = wakeups;
        this.json = json;
    }

    public record Created(UUID id, String identifier, UUID task) {}

    /** Socket Mode /issue submits the prompt to quick-create without creating a chat or an issue first. */
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean quickCreate(UUID workspace, UUID sender, UUID agent, String prompt) {
        record Target(UUID runtime, UUID owner, List<String> tools) {}
        var target = jdbc.sql("""
                SELECT runtime_id, owner_id, composio_toolkit_allowlist FROM agent
                 WHERE workspace_id=? AND id=? AND archived_at IS NULL AND runtime_id IS NOT NULL
                """).params(workspace, agent).query((rs, i) -> {
                    var tools = rs.getArray("composio_toolkit_allowlist");
                    return new Target(rs.getObject(1, UUID.class), rs.getObject(2, UUID.class),
                            tools == null ? List.of() : List.of((String[]) tools.getArray()));
                }).optional().orElse(null);
        if (target == null) return false;
        var sealer = overlays.getIfAvailable();
        var overlay = sealer == null ? SealedOverlay.EMPTY
                : sealer.buildAndSeal(workspace, sender, agent, target.owner(), target.tools());
        if (overlay == null) overlay = SealedOverlay.EMPTY;
        if (jdbc.sql("""
                SELECT id FROM agent WHERE workspace_id=? AND id=? AND archived_at IS NULL AND runtime_id=?
                FOR UPDATE
                """).params(workspace, agent, target.runtime()).query(UUID.class).optional().isEmpty()) return false;
        UUID task = UuidV7.next();
        var context = json.createObjectNode().put("type", "quick_create").put("workspace_id", workspace.toString())
                .put("requester_id", sender.toString()).put("prompt", prompt);
        boolean inserted = jdbc.sql(QUICK_CREATE).param("id", task).param("agent_id", agent).param("runtime_id", target.runtime())
                .param("priority", TaskQueueService.priorityToInt("high")).param("context", context.toString(), Types.OTHER)
                .param("usage_squad_id", null, Types.OTHER).param("originator_user_id", sender)
                .param("accountable_user_id", sender).param("originator_source", "direct_human")
                .param("runtime_mcp_overlay", overlay.sealedOverlayJson(), Types.OTHER)
                .param("runtime_connected_apps", overlay.connectedAppsJson(), Types.OTHER)
                .param("trigger_evidence_kind", null, Types.VARCHAR).param("trigger_evidence_ref_id", null, Types.OTHER)
                .query((rs, i) -> true).optional().orElse(false);
        if (inserted) {
            tasks.recordHumanDelegation(sender, null);
            WorkspaceEvent.publish(events, new WorkspaceEvent("task:queued", workspace, "system", null,
                    Map.of("task_id", task.toString(), "agent_id", agent.toString(), "issue_id", "", "status", "queued"), null));
            IssueActorSupport.runPostCommit(() -> wakeups.notifyTaskAvailable(target.runtime(), agent, task));
        }
        return inserted;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public Created create(UUID workspace, UUID sender, UUID agent, String platform, UUID session,
            String title, String description, Instant mediaUntil) {
        IssueApiException.checkMaxChars("title", title, IssueApiException.ISSUE_TITLE_MAX_CHARS);
        IssueApiException.checkMaxChars("description", description, IssueApiException.ISSUE_DESCRIPTION_MAX_CHARS);
        WakeupWrite.bind(jdbc, "member", sender, null);
        String origin = "feishu".equals(platform) ? "lark_chat" : platform + "_chat";
        int number = sources.allocateNextIssueNumberInTx(workspace);
        UUID id = UuidV7.next();
        var issue = jdbc.sql("""
                INSERT INTO issue (id, workspace_id, number, title, description, status, priority,
                    assignee_type, assignee_id, creator_type, creator_id, requester_user_id, origin_type, origin_id)
                VALUES (?, ?, ?, ?, NULLIF(?, ''), 'todo', 'none', 'agent', ?, 'member', ?, ?, ?, ?)
                RETURNING *
                """).params(id, workspace, number, title, description, agent, sender, sender, origin, session)
                .query(projection::readIssueRow).single();
        if (!description.isEmpty()) {
            jdbc.sql(REVISION).param("issue_id", id).param("workspace_id", workspace)
                    .param("revision", issue.descriptionRevision() == null ? 1L : issue.descriptionRevision())
                    .param("content", description).update();
        }
        var view = projection.projectIssueUnfiltered(workspace, issue);
        BusinessEvent.ISSUE_CREATED.record(events, "manual", "");
        WorkspaceEvent.publish(events, new WorkspaceEvent("issue:created", workspace, "member", sender,
                Map.of("issue", view), null));
        var task = tasks.enqueueIssueTask(new IssueTaskEnqueueRequest(workspace, id, agent, "none", RunOrigin.DERIVED,
                sender, null, List.of(), false, false, null, null, null, null, false, false, null,
                mediaUntil, mediaUntil != null));
        return new Created(id, view.identifier(), task.id());
    }
}
