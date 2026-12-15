package ai.multica.server.daemon;

import ai.multica.server.UuidV7;
import ai.multica.server.chat.ChatQuickActions;
import ai.multica.server.ops.BusinessEvent;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.redact.Redact;
import ai.multica.server.tasks.TaskRecord;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/** Completes the transcript in the same transaction that marks its task terminal. */
@Component
final class DaemonChatCompletion {
    private static final SqlcQueries CHAT = SqlcQueries.load("chat.sql");
    private static final SqlcQueries WAKEUPS = SqlcQueries.load("chat_wakeup.sql");
    private static final SqlcQueries ATTACHMENT = SqlcQueries.load("attachment.sql");
    private static final String NO_RESPONSE = "The agent finished this turn without a text reply.";
    private final JdbcClient jdbc;
    private final ApplicationEventPublisher events;
    private final ChatQuickActions quickActions;

    private record Session(UUID owner, String title, boolean direct) {}
    private record Reply(UUID id, String content, String kind, Timestamp created, Long elapsed) {}

    DaemonChatCompletion(JdbcClient jdbc, ApplicationEventPublisher events, ChatQuickActions quickActions) {
        this.quickActions = quickActions;
        this.jdbc = jdbc;
        this.events = events;
    }

    void complete(TaskRecord task, UUID workspace, String output, String sessionId, String workDir, String retired) {
        Session session = jdbc.sql("""
                SELECT creator_id, title, status='active' AND NOT is_agent_intro AS direct
                FROM chat_session WHERE id=:id AND workspace_id=:workspace AND agent_id=:agent
                """).param("id", task.chatSessionId()).param("workspace", workspace).param("agent", task.agentId())
                .query((rs, i) -> new Session(rs.getObject("creator_id", UUID.class), rs.getString("title"),
                        rs.getBoolean("direct"))).optional().orElse(null);
        if (session == null) return;

        jdbc.sql(CHAT.statement("UpdateChatSessionSession"))
                .param("id", task.chatSessionId()).param("session_id", sessionId, Types.VARCHAR)
                .param("work_dir", workDir, Types.VARCHAR)
                .param("runtime_id", sessionId == null ? null : task.runtimeId(), Types.OTHER).update();
        if (retired != null) {
            jdbc.sql(CHAT.statement("ClearChatSessionSessionIfMatches"))
                    .param("id", task.chatSessionId()).param("session_id", retired)
                    .param("runtime_id", task.runtimeId()).update();
        }

        Reply reply = writeReply(task, workspace, visibleBody(output));
        if (session.owner() == null) return;
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("chat_session_id", task.chatSessionId().toString());
        payload.put("task_id", task.id().toString());
        boolean message = reply != null && "message".equals(reply.kind());
        boolean channel = message && channelOrigin(task);
        boolean suggest = message && quickActions.eligible(task, reply.content(), channel);
        if (suggest) payload.put("quick_actions_pending", true);
        if (reply != null) {
            payload.put("message_id", reply.id().toString());
            payload.put("message_kind", reply.kind());
            if (!reply.content().isEmpty()) payload.put("content", reply.content());
            payload.put("created_at", DaemonRuntimeCatalog.formatRfc3339Nano(reply.created().toInstant()));
            if (reply.elapsed() != null && reply.elapsed() > 0) payload.put("elapsed_ms", reply.elapsed());
            if (session.direct() && message && !channel) {
                String title = session.title() == null ? "" : session.title().strip();
                payload.put("notification", Map.of("workspace_id", workspace.toString(),
                        "title", title.isEmpty() ? "Chat reply" : title));
            }
        }
        // A silent check still clears typing for the owner. It must never send the hidden prompt or the reply.
        WorkspaceEvent.publish(events, new WorkspaceEvent("chat:done", workspace, "system", null, payload, session.owner()));
        if (suggest) quickActions.scheduleAfterReply(workspace, session.owner(), task);
    }

    private boolean channelOrigin(TaskRecord task) {
        return jdbc.sql(CHAT.statement("GetTaskChannelOrigin", "id")).param("id", task.id())
                .query((rs, i) -> rs.getBoolean("channel_ingested")).optional().orElse(true);
    }

    private Reply writeReply(TaskRecord task, UUID workspace, String body) {
        if (body.toLowerCase(java.util.Locale.ROOT).contains("file://")) {
            BusinessEvent.CHAT_OUTPUT_LOCAL_PATH.record(events, "file_url");
        } else if (task.workDir() != null && !task.workDir().isEmpty() && body.contains(task.workDir())) {
            BusinessEvent.CHAT_OUTPUT_LOCAL_PATH.record(events, "workdir_path");
        }
        boolean attachments = jdbc.sql(ATTACHMENT.statement("CountUnboundChatAttachmentsForTask"))
                .param("workspace_id", workspace).param("task_id", task.id()).query(Long.class).single() > 0;
        UUID input = task.chatInputTaskId() == null ? task.id() : task.chatInputTaskId();
        boolean empty = body.isBlank();
        if (!attachments && (silentWakeup(task, input, empty) || (empty && channelOrigin(task)))) return null;

        String kind = "message";
        if (!empty) {
            body = Redact.text(body);
            if (jdbc.sql(CHAT.statement("TaskInputIsOnboardingKickoffOnly")).param("task_id", input)
                    .query(Boolean.class).single()) kind = "onboarding_opening";
        } else if (attachments) {
            body = "";
        } else {
            body = NO_RESPONSE;
            kind = "no_response";
        }

        Long elapsed = task.createdAt() == null || task.completedAt() == null ? null
                : Math.max(0, Duration.between(task.createdAt(), task.completedAt()).toMillis());
        Reply reply = jdbc.sql("""
                INSERT INTO chat_message(id, chat_session_id, role, content, task_id, elapsed_ms, message_kind)
                VALUES (:id,:session,'assistant',:content,:task,:elapsed,:kind)
                RETURNING id,content,message_kind,created_at,elapsed_ms
                """)
                .param("id", UuidV7.next()).param("session", task.chatSessionId()).param("content", body)
                .param("task", task.id()).param("elapsed", elapsed, Types.BIGINT).param("kind", kind)
                .query((rs,i) -> new Reply(rs.getObject("id", UUID.class), rs.getString("content"),
                        rs.getString("message_kind"), rs.getTimestamp("created_at"), rs.getObject("elapsed_ms", Long.class)))
                .single();
        if (attachments) {
            jdbc.sql(ATTACHMENT.statement("BindChatAttachmentsToMessage"))
                    .param("chat_message_id", reply.id()).param("workspace_id", workspace).param("task_id", task.id())
                    .query(UUID.class).list();
        }
        return reply;
    }

    private boolean silentWakeup(TaskRecord task, UUID input, boolean empty) {
        record Hidden(UUID message, UUID session, UUID wakeup) {}
        Hidden hidden = jdbc.sql(WAKEUPS.statement("GetChatWakeupInputForTask", "id")).param("id", input)
                .query((rs, i) -> new Hidden(rs.getObject("id", UUID.class), rs.getObject("chat_session_id", UUID.class),
                        rs.getObject("wakeup_id", UUID.class))).optional().orElse(null);
        if (hidden == null || !task.chatSessionId().equals(hidden.session())) return false;
        if (!empty) {
            if (hidden.wakeup() == null) return false;
            UUID checked = jdbc.sql(WAKEUPS.statement("GetChatWakeup", "id")).param("id", hidden.wakeup())
                    .query((rs, i) -> rs.getObject("last_checkin_task_id", UUID.class)).optional().orElse(null);
            if (!task.id().equals(checked) && !input.equals(checked)) return false;
        }
        jdbc.sql(WAKEUPS.statement("DeleteChatWakeupInput", "id")).param("id", hidden.message()).update();
        return true;
    }

    static String visibleBody(String output) {
        String body = decodeParagraphs(output);
        String trimmed = body.replace("\r\n", "\n").stripTrailing();
        String fence = "\u0060\u0060\u0060";
        if (!trimmed.endsWith("\n" + fence)) return body;
        String open = fence + "quick-actions\n";
        String prefix = trimmed.substring(0, trimmed.length() - 4);
        int start = prefix.lastIndexOf("\n" + open);
        if (start < 0 && !prefix.startsWith(open)) return body;
        if (prefix.indexOf("\n" + fence, start + 1 + open.length()) >= 0) return body;
        return start < 0 ? "" : prefix.substring(0, start).stripTrailing();
    }

    private static String decodeParagraphs(String value) {
        if (value.indexOf('\n') >= 0 || value.indexOf('\r') >= 0 || !value.contains("\\n\\n")) return value;
        StringBuilder result = new StringBuilder(value.length());
        boolean paragraph = false;
        for (int i = 0; i < value.length(); i++) {
            if (value.charAt(i) == '\\' && i + 1 < value.length()) {
                if (value.charAt(i + 1) == 'n') {
                    paragraph |= value.startsWith("\\n\\n", i);
                    result.append('\n');
                    i++;
                    continue;
                }
                if (value.charAt(i + 1) == '\\') result.append(value.charAt(i++));
            }
            result.append(value.charAt(i));
        }
        return paragraph ? result.toString() : value;
    }
}
