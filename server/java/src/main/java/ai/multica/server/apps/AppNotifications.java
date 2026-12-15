package ai.multica.server.apps;

import static ai.multica.server.apps.AppStore.Query.APPS;
import static ai.multica.server.apps.AppStore.Query.INBOX;
import static ai.multica.server.apps.AppStore.Query.WAKEUP;
import static ai.multica.server.apps.AppStore.values;
import static ai.multica.server.apps.Apps.slug;

import ai.multica.server.UuidV7;
import ai.multica.server.apps.AppStore.Row;
import ai.multica.server.chat.ChatService;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.tasks.TaskQueueService;
import ai.multica.server.tasks.TaskWakeupBroadcaster;
import ai.multica.server.workers.ReplicaJob;
import jakarta.servlet.http.HttpServletRequest;
import java.sql.Types;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.event.EventListener;
import org.springframework.jdbc.support.SqlArrayValue;

@Configuration(proxyBeanMethods = false)
class AppNotifications {
    private static final Logger LOG = LoggerFactory.getLogger(AppNotifications.class);
    private static final String ASK = "app_connect_requested";
    private static final String RESULT = "app_action_result";
    private final Apps apps;
    private final AppStore db;
    private final AppOverlay overlay;
    private final ApplicationEventPublisher events;
    private final TaskWakeupBroadcaster wakeups;
    private final ObjectProvider<ChatService> chats;
    private final ObjectProvider<HttpServletRequest> request;

    AppNotifications(Apps apps, AppOverlay overlay, ApplicationEventPublisher events, TaskWakeupBroadcaster wakeups,
                     ObjectProvider<ChatService> chats, ObjectProvider<HttpServletRequest> request) {
        this.apps = apps;
        this.db = apps.db;
        this.overlay = overlay;
        this.events = events;
        this.wakeups = wakeups;
        this.chats = chats;
        this.request = request;
    }

    @Bean
    ReplicaJob connectedAppRequestSweeper() {
        return new ReplicaJob("connected-app-requests", Duration.ofMinutes(1), Duration.ofMinutes(1), Duration.ofSeconds(55), this::sweep);
    }

    void sweep() {
        if (!apps.enabled()) return;
        for (var row : db.rows(APPS, "ExpireDueAppActionRequests")) changed(new Apps.Decided(row));
        for (var row : db.rows(APPS, "ClaimAppActionRequestReminders")) {
            deliver(row, row.id("approver_user_id"), "app_action_reminder");
        }
    }

    @EventListener
    void blocked(AppCalls.Blocked block) {
        var run = block.run();
        var row = new Row();
        row.putAll(values("workspace_id", run.workspace(), "approver_user_id", run.user(), "task_id", run.task(),
                "agent_id", run.agent(), "issue_id", run.issue(), "chat_session_id", run.chat(), "toolkit_slug", block.slug(),
                "account_scope", block.scope(), "action_class", block.action(), "tool_slug", block.tool(), "status", "blocked",
                "kind", "action", "summary", "", "expires_at", ""));
        deliver(row, run.user(), RESULT);
    }

    @EventListener
    void changed(Apps.Decided change) {
        var row = change.request();
        UUID ws = row.id("workspace_id"), user = row.id("approver_user_id");
        String status = row.str("status");
        var payload = row.fields("issue_id chat_session_id status");
        payload.put("request_id", row.id());
        WorkspaceEvent.publish(events, new WorkspaceEvent("app_request:changed", ws, "system", null, payload,
                row.id("issue_id") == null ? user : null));
        try {
            if ("pending".equals(status)) {
                if (AppRequests.team(row)) tellAdmins(row, recipients(row));
                else deliver(row, user, ASK);
                return;
            }
            if (AppRequests.team(row)) endTeamNotice(row);
            if ("expired".equals(status) || (row.id("task_id") == null && ("approved".equals(status)
                    || ("rejected".equals(status) && !user.equals(row.id("decided_by")))))) deliver(row, user, RESULT);
        } catch (RuntimeException e) {
            LOG.warn("App request notice failed for {}", row.id());
        }
        if (row.id("task_id") != null && Set.of("approved", "failed", "rejected").contains(status)) {
            try {
                resume(row);
            } catch (RuntimeException e) {
                LOG.warn("App request {} could not resume the task ({})", row.id(), e.getClass().getSimpleName());
            }
        }
    }

    private Set<UUID> recipients(Row row) {
        UUID ws = row.id("workspace_id"), actor = row.id("approver_user_id");
        var admins = new HashSet<>(db.jdbc.sql("SELECT user_id FROM member WHERE workspace_id = ? AND role IN ('owner','admin')")
                .param(ws).query(UUID.class).list());
        if (row.id("task_id") == null) admins.remove(actor);
        else if (admins.contains(actor)) return Set.of(actor);
        if (row.id("agent_id") != null) {
            var owner = db.jdbc.sql("SELECT owner_id FROM agent WHERE id=? AND workspace_id=?")
                    .params(row.id("agent_id"), ws).query(UUID.class).optional();
            if (owner.isPresent() && admins.contains(owner.get())) return Set.of(owner.get());
        }
        return admins;
    }

    private void tellAdmins(Row row, Set<UUID> admins) {
        if (admins.isEmpty()) return;
        var waiting = new HashSet<>(admins);
        db.rows(APPS, "ListTeamConnectNotifiedRecipients", row.id("workspace_id"), slug(row),
                values("recipient_ids", new SqlArrayValue("uuid", admins.toArray()))).forEach(r -> waiting.remove(r.id("recipient_id")));
        for (var admin : waiting) deliver(row, admin, ASK);
    }

    private void endTeamNotice(Row row) {
        UUID ws = row.id("workspace_id");
        var holders = new HashSet<UUID>();
        db.rows(APPS, "ListAppRequestInboxHolders", ws, values("request_ids", new SqlArrayValue("text", row.id().toString())))
                .forEach(r -> holders.add(r.id("recipient_id")));
        if (!"expired".equals(row.str("status"))) {
            for (var archived : db.rows(APPS, "ArchiveAppRequestInbox", ws,
                    values("request_id", row.id().toString(), "keep_recipient_id", row.id("decided_by")))) {
                WorkspaceEvent.publish(events, new WorkspaceEvent("inbox:archived", ws, "system", null,
                        values("request_id", row.id(), "reason", row.id("decided_by") == null ? "app_request_withdrawn" : "app_request_decided"),
                        archived.id("recipient_id")));
            }
        }
        if (holders.isEmpty()) return;
        for (var pending : db.rows(APPS, "ListPendingTeamConnectRequests", ws, slug(row))) {
            var eligible = new HashSet<>(recipients(pending));
            eligible.retainAll(holders);
            tellAdmins(pending, eligible);
            holders.removeAll(eligible);
            if (holders.isEmpty()) break;
        }
    }

    private String text(String sql, UUID id, String fallback) {
        if (id == null) return fallback;
        return db.jdbc.sql(sql).param(id).query(String.class).optional().filter(s -> !s.isEmpty()).orElse(fallback);
    }

    private void deliver(Row row, UUID recipient, String type) {
        UUID ws = row.id("workspace_id"), issue = row.id("issue_id");
        boolean member = row.id("task_id") == null;
        UUID actor = row.id(member ? "approver_user_id" : "agent_id");
        String label = AppOverlay.displayName(slug(row));
        String name = member ? text("SELECT name FROM \"user\" WHERE id=?", actor, "A member")
                : text("SELECT name FROM agent WHERE id=?", actor, "Agent");
        String title = issue != null ? text("SELECT title FROM issue WHERE id=?", issue, name)
                : text("SELECT title FROM chat_session WHERE id=?", row.id("chat_session_id"), member ? label : name);
        String message;
        if (RESULT.equals(type)) {
            if (db.jdbc.sql("""
                    SELECT EXISTS (SELECT 1 FROM notification_preference WHERE workspace_id = ?
                         AND user_id = ? AND preferences->>'agent_activity' = 'muted')
                    """).params(ws, recipient).query(Boolean.class).single()) return;
            message = switch (row.str("status")) {
                case "approved" -> "An admin connected the team " + label + " account you asked for";
                case "rejected" -> "An admin declined your request for a team " + label + " account";
                case "blocked" -> "A rule blocked " + name + " from running " + label + " · " + row.str("tool_slug");
                default -> member ? "Your request for a team " + label + " account expired without an answer"
                        : name + "'s request to " + ("connect".equals(row.str("kind")) ? "connect " + label
                        : "run " + label + " · " + row.str("tool_slug")) + " expired without an answer";
            };
        } else if (ASK.equals(type)) {
            message = name + " asks you to connect " + label;
            if (AppRequests.team(row)) message = name + " asks for a team " + label + " account";
            else if (!overlay.bindings(ws, actor).containsKey(slug(row))) message = name + " asks you to add " + label + " and connect your account";
        } else message = name + " is still waiting for your confirmation on " + label + " · " + row.str("tool_slug") + "; it expires in 2 hours";
        var details = row.fields("task_id status kind toolkit_slug tool_slug action_class agent_id account_scope chat_session_id summary expires_at");
        details.put("request_id", row.id());
        Row item = db.query(INBOX, "CreateInboxItem", ws, "member", recipient, type, RESULT.equals(type) ? "info" : "action_required",
                issue, title, message, member ? "member" : "agent", actor).param("p10", db.encode(details), Types.OTHER)
                .param("id", UuidV7.next()).query(db::row).optional().orElse(null);
        if (item == null) return;
        String event = item.get("snoozed_until") == null ? "inbox:new" : "inbox:snoozed";
        var payload = item.fields("id workspace_id recipient_type recipient_id type severity issue_id title body actor_type actor_id "
                + "details created_at read archived snoozed_until snoozed_at");
        WorkspaceEvent.publish(events, new WorkspaceEvent(event, ws, member ? "member" : "agent", actor,
                Map.of("item", payload), recipient));
    }

    private static String note(Row row) {
        String label = AppOverlay.displayName(slug(row)), id = row.id().toString();
        boolean connect = "connect".equals(row.str("kind"));
        String action = label + " request " + id + " (" + row.str("tool_slug") + ")";
        if ("rejected".equals(row.str("status"))) {
            String message = connect ? "The person declined to connect " + label + " (request " + id + ")."
                    : "The person declined your " + action + ".";
            if (AppRequests.team(row) && !row.id("approver_user_id").equals(row.id("decided_by"))) {
                message = "A workspace admin declined to connect a team " + label + " account (request " + id + ").";
            }
            if (!row.str("reason").isEmpty()) message += " Their reason: " + row.str("reason");
            return message + " Do not retry the same call. Continue without it, or adjust your plan and explain in your reply.";
        }
        if ("failed".equals(row.str("status"))) return "Your " + action + " was approved, but running it failed: "
                + row.str("error") + ". Decide how to continue; do not resubmit the same call unless the failure was transient.";
        if (connect) return "The " + label + " account you asked for (request " + id + ") is now connected. Continue the task and use the app.";
        return "Your " + action + " was approved and Multica ran it. Result:\n```json\n" + row.str("result")
                + "\n```\nContinue the task from here. Do not call the tool again for this request.";
    }

    private void resume(Row row) {
        UUID ws = row.id("workspace_id"), actor = row.id("approver_user_id"), agent = row.id("agent_id");
        if (!overlay.canUse(ws, agent, actor)) return;
        UUID issue = row.id("issue_id"), chat = row.id("chat_session_id");
        String note = note(row);
        if (issue == null) {
            if (chat != null) {
                String role = db.jdbc.sql("SELECT role FROM member WHERE workspace_id=? AND user_id=?").params(ws, actor).query(String.class).single();
                chats.getObject().sendMessage(request.getObject(), new ReadContext(actor, ws, role, chat.toString(), "", List.of(), false),
                        chat.toString(), db.json.createObjectNode().put("content", "[Multica] " + note));
            }
            return;
        }
        Row source = db.jdbc.sql("""
                SELECT a.runtime_id, a.owner_id, i.priority, i.triage_state
                FROM issue i JOIN agent a ON a.workspace_id=i.workspace_id
                LEFT JOIN project p ON p.id=i.project_id AND p.workspace_id=i.workspace_id
                WHERE i.id=? AND i.workspace_id=? AND a.id=? AND a.runtime_id IS NOT NULL AND a.archived_at IS NULL
                  AND (p.visibility IS DISTINCT FROM 'private' OR (
                    EXISTS (SELECT 1 FROM project_member pm WHERE pm.project_id=p.id AND pm.user_id=?) AND
                    EXISTS (SELECT 1 FROM project_member pm WHERE pm.project_id=p.id AND pm.user_id=a.owner_id)))
                """).params(issue, ws, agent, actor).query(db::row).optional().orElse(null);
        if (source == null) return;
        var waiting = db.find(WAKEUP, "FindWaitingIssueRun", values("issue_id", issue, "agent_id", agent, "originator_user_id", actor));
        if (waiting != null && db.query(APPS, "AppendQueuedTaskHandoffNote", waiting.id(), values("note", note)).update() > 0) return;
        if (!source.str("triage_state").isEmpty()) return;
        var sealed = overlay.buildAndSeal(ws, actor, agent, source.id("owner_id"), List.of());
        Row task = db.query(WAKEUP, "CreateWakeupTask", values("agent_id", agent, "runtime_id", source.id("runtime_id"),
                "issue_id", issue, "priority", TaskQueueService.priorityToInt(source.str("priority")), "trigger_comment_id", null,
                "trigger_summary", "App request decided", "handoff_note", note, "coalesced_comment_ids", null,
                "force_fresh_session", false, "is_leader_task", false, "squad_id", null, "usage_squad_id", null, "head_sha", null,
                "wakeup_context", "{}", "originator_user_id", actor, "accountable_user_id", actor, "originator_source", "direct_human",
                "delegated_from_task_id", null, "rule_version_id", null, "rerun_of_task_id", null, "trigger_evidence_kind", "app_action_request",
                "trigger_evidence_ref_id", row.id(), "id", UuidV7.next())).param("runtime_mcp_overlay", sealed.sealedOverlayJson(), Types.OTHER)
                .param("runtime_connected_apps", sealed.connectedAppsJson(), Types.OTHER).query(db::row).single();
        WorkspaceEvent.publish(events, new WorkspaceEvent(ws, "task:queued", "system", null,
                values("task_id", task.id(), "agent_id", agent, "issue_id", issue, "status", "queued")));
        wakeups.notifyTaskAvailable(task.id("runtime_id"), agent, task.id());
    }
}
