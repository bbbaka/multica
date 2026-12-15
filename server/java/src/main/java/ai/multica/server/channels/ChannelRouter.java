package ai.multica.server.channels;

import ai.multica.server.UuidV7;
import ai.multica.server.auth.AccountPolicy;
import ai.multica.server.channels.ChannelProvider.Inbound;
import ai.multica.server.channels.ChannelProvider.Installation;
import ai.multica.server.channels.ChannelProvider.Target;
import ai.multica.server.chat.ChatAccessSupport;
import ai.multica.server.issues.ChannelIssueService;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import ai.multica.server.tasks.ChatTaskEnqueueRequest;
import ai.multica.server.tasks.TaskQueueService;
import ai.multica.server.workers.ReplicaJob;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

/** Shared account, invocation, session and input-batch boundary for every inbound transport. */
@Service
final class ChannelRouter {
    private static final Logger LOG = LoggerFactory.getLogger(ChannelRouter.class);
    private static final SqlcQueries CHANNEL = SqlcQueries.load("channel.sql");
    private static final SqlcQueries CHAT = SqlcQueries.load("chat.sql");
    // Match the ownership boundary of LinkUnownedChannelChatMessagesToTask. A reply from an older
    // running input batch may arrive late, but a newer direct-chat turn fences older orphaned input.
    private static final String PENDING = """
            m.role='user' AND m.channel_ingested AND m.task_id IS NULL AND m.message_kind<>'channel_command'
            AND NOT EXISTS (
                SELECT 1 FROM chat_message prior
                LEFT JOIN agent_task_queue turn ON turn.id=prior.task_id
                LEFT JOIN agent_task_queue batch ON batch.id=COALESCE(turn.chat_input_task_id,turn.id)
                WHERE prior.chat_session_id=m.chat_session_id AND prior.role<>'user'
                  AND (prior.created_at,prior.id)>(m.created_at,m.id)
                  AND (batch.id IS NULL OR batch.created_at>m.created_at))
            """;
    private static final Pattern CONTROL = Pattern.compile("^/(new|clear|issue|help)(?=\\s|$)");
    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final AccountPolicy accounts;
    private final ChatAccessSupport access;
    private final ChannelIssueService issues;
    private final TaskQueueService tasks;
    private final Environment env;
    private final ObjectProvider<ChannelSupervisor> supervisor;
    private final ApplicationEventPublisher events;
    private final ChannelMediaPipeline media;
    private final ChannelActivity activity;
    private record Batch(UUID session, long revision) {}
    private volatile Batch cursor;

    ChannelRouter(JdbcClient jdbc, TransactionTemplate tx, AccountPolicy accounts, ChatAccessSupport access,
            ChannelIssueService issues, TaskQueueService tasks, Environment env, ObjectProvider<ChannelSupervisor> supervisor,
            ApplicationEventPublisher events, ChannelMediaPipeline media, ChannelActivity activity) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.accounts = accounts;
        this.access = access;
        this.issues = issues;
        this.tasks = tasks;
        this.env = env;
        this.supervisor = supervisor;
        this.events = events;
        this.media = media;
        this.activity = activity;
    }

    private record Sender(UUID id, String email, boolean member) {}
    private record Route(UUID id, UUID session, long revision, long context) {}
    record Outcome(UUID session, UUID message, UUID sender, UUID issue, UUID issueTask, String reply) {
        static Outcome answer(String body) { return new Outcome(null, null, null, null, null, body); }
        @Override public String toString() { return "Channel result " + session; }
    }

    Outcome receive(Installation row, Inbound in) {
        Target target = in.target();
        if (target.sender().isBlank() || target.chat().isBlank() || target.message().isBlank()
                || in.text().isBlank() && in.attachments().isEmpty()) return Outcome.answer("");
        return tx.execute(status -> {
            boolean live = jdbc.sql("""
                    SELECT EXISTS (SELECT 1 FROM channel_installation i
                      JOIN workspace w ON w.id=i.workspace_id
                      JOIN agent a ON a.id=i.agent_id AND a.workspace_id=i.workspace_id AND a.archived_at IS NULL
                      WHERE i.id=? AND i.workspace_id=? AND i.agent_id=? AND i.channel_type=?
                        AND i.status='active' AND i.installer_user_id=?
                        AND (i.config-'first_message_received_at')=(?::jsonb-'first_message_received_at'))
                    """).params(row.id(), row.workspace(), row.agent(), row.platform(), row.installer(), row.config().toString())
                    .query(Boolean.class).single();
            if (!live) return drop(row, target, "revoked_installation", "");
            UUID token = jdbc.sql(CHANNEL.statement("ClaimChannelInboundDedup", "installation_id", "message_id"))
                    .param("installation_id", row.id()).param("message_id", target.message())
                    .query((rs, i) -> rs.getObject("claim_token", UUID.class)).optional().orElse(null);
            if (token == null) return drop(row, target, "duplicate", "");
            Outcome result = handle(row, in);
            int marked = jdbc.sql(CHANNEL.statement("MarkChannelInboundDedupProcessed", "installation_id", "message_id", "claim_token"))
                    .param("installation_id", row.id()).param("message_id", target.message()).param("claim_token", token).update();
            if (marked != 1) throw new IllegalStateException("Channel claim lost");
            media.submit(row, in, result);
            activity.submit(row, in, result);
            return result;
        });
    }

    private Outcome handle(Installation row, Inbound in) {
        var target = in.target();
        if (target.group() && !in.addressed()) return drop(row, target, "not_addressed_in_group", "");
        var sender = jdbc.sql("""
                SELECT b.multica_user_id, u.email, m.user_id IS NOT NULL AS member
                FROM channel_user_binding b
                LEFT JOIN member m ON m.workspace_id=b.workspace_id AND m.user_id=b.multica_user_id
                LEFT JOIN "user" u ON u.id=m.user_id
                WHERE b.installation_id=? AND b.workspace_id=? AND b.channel_type=? AND b.channel_user_id=?
                """).params(row.id(), row.workspace(), row.platform(), target.sender())
                .query((rs, i) -> new Sender(rs.getObject(1, UUID.class), rs.getString(2), rs.getBoolean(3)))
                .optional().orElse(null);
        if (sender == null) return drop(row, target, "unbound_user", bindingPrompt(row, target));
        if (!sender.member() || sender.email() == null) return drop(row, target, "non_workspace_member", "");
        if (!accounts.allows(sender.email()) || AccountPolicy.disabled(sender.id().toString(), sender.email())) {
            return drop(row, target, "access_not_allowed", "");
        }
        var agent = access.loadAgentInWorkspace(row.workspace(), row.agent());
        if (!access.memberMayInvokeAgent(row.workspace(), sender.id(), agent)) {
            return drop(row, target, "invocation_not_allowed", "You do not have permission to invoke this agent.");
        }
        String command = in.command().replace("\0", "").stripLeading();
        var parsed = CONTROL.matcher(command);
        String action = parsed.find() ? parsed.group(1) : "";
        if ("help".equals(action)) return Outcome.answer("/new starts a chat. /clear resets context. /issue <title> creates an issue.");
        boolean start = "new".equals(action);
        boolean clear = "clear".equals(action);
        boolean issue = "issue".equals(action);
        if ("slack".equals(row.platform()) && target.message().startsWith("slash:")) {
            if (issue) {
                String prompt = command.substring(parsed.end()).strip();
                if (prompt.isEmpty()) return Outcome.answer("Usage: /issue <description>");
                return Outcome.answer(issues.quickCreate(row.workspace(), sender.id(), row.agent(), prompt)
                        ? "Issue creation queued." : "This agent is currently unavailable.");
            }
            if (target.group()) return Outcome.answer("Use this command in a direct message or mention the bot in a thread.");
        }
        String body = in.text().replace("\0", "");
        if (start || clear) body = command.substring(parsed.end()).strip();
        boolean hasBody = !body.isBlank() || !in.attachments().isEmpty();
        Route route = route(row, target, sender.id(), start, hasBody ? body : "");
        if (route == null) return Outcome.answer("This conversation has been archived.");
        UUID session = route.session();
        long revision = route.context();
        if (clear) {
            revision = jdbc.sql(CHANNEL.statement("AdvanceChannelChatContextGeneration"))
                    .param("chat_session_id", session).param("current_revision", revision)
                    .param("history_boundary_message_id", target.message()).param("has_message_body", hasBody)
                    .query((rs, i) -> rs.getLong("revision")).single();
        } else {
            jdbc.sql(CHANNEL.statement("ResolveChannelChatContextHistoryStart")).param("chat_session_id", session)
                    .param("revision", revision).param("history_start_message_id", target.message()).update();
        }
        if (!hasBody) return Outcome.answer(start ? "New chat started." : "Context cleared.");
        if (!issue) {
            jdbc.sql(CHANNEL.statement("SetChannelChatContextInitiator")).param("chat_session_id", session)
                    .param("revision", revision).param("initiator_user_id", sender.id()).query(UUID.class).single();
            jdbc.sql(CHANNEL.statement("SetChannelChatContextReplyTarget")).param("chat_session_id", session)
                    .param("revision", revision).param("last_message_id", target.message())
                    .param("last_thread_id", emptyNull(target.thread()), Types.VARCHAR).param("last_sender_id", target.sender()).update();
        }
        UUID message = UuidV7.next();
        boolean media = !in.attachments().isEmpty();
        Timestamp deadline = jdbc.sql("""
                INSERT INTO chat_message(id,chat_session_id,role,content,message_kind,channel_ingested,
                                         channel_context_revision,channel_media_pending_until)
                VALUES (?,?,'user',?,?,true,?,CASE WHEN ? THEN now()+interval '45 seconds' END)
                RETURNING channel_media_pending_until
                """).params(message, session, body, issue ? "channel_command" : "message", revision, media)
                .query((rs, i) -> rs.getTimestamp(1)).optional().orElse(null);
        jdbc.sql(CHANNEL.statement("UpdateChannelChatSessionBindingReplyTarget")).param("reply_chat_session_id", session)
                .param("last_message_id", target.message()).param("last_thread_id", emptyNull(target.thread()), Types.VARCHAR).update();
        jdbc.sql(CHAT.statement("TouchChatSession", "id")).param("id", session).update();
        UUID creator = jdbc.sql("SELECT creator_id FROM chat_session WHERE id=?").param(session).query(UUID.class).single();
        WorkspaceEvent.publish(events, new WorkspaceEvent("chat:message", row.workspace(), "member", sender.id(),
                Map.of("chat_session_id", session, "message_id", message, "content", body,
                        "role", "user", "created_at", Instant.now().toString()), creator));
        if (!issue) return new Outcome(session, message, sender.id(), null, null, "");
        String[] parts = command.substring(parsed.end()).split("\\n", 2);
        String title = parts[0].strip();
        if (title.isBlank()) return new Outcome(session, message, sender.id(), null, null, "Usage: /issue <title>");
        var created = issues.create(row.workspace(), sender.id(), row.agent(), row.platform(), session, title,
                parts.length > 1 ? parts[1].stripTrailing() : "", deadline == null ? null : deadline.toInstant());
        return new Outcome(session, message, sender.id(), created.id(), created.task(), "Created " + created.identifier() + " " + title);
    }

    private Route route(Installation row, Target target, UUID sender, boolean start, String body) {
        String key = target.key();
        jdbc.sql("SELECT pg_advisory_xact_lock(hashtext(?), hashtext(?))")
                .params(row.id().toString(), key).query((rs, i) -> true).single();
        UUID session = jdbc.sql("SELECT chat_session_id FROM channel_chat_session_binding WHERE installation_id=? AND channel_chat_id=? AND retired_at IS NULL")
                .params(row.id(), key).query(UUID.class).optional().orElse(null);
        long next = 1;
        if (session != null) {
            var current = jdbc.sql("SELECT status FROM chat_session WHERE id=? AND workspace_id=? AND agent_id=? FOR KEY SHARE")
                    .params(session, row.workspace(), row.agent()).query(String.class).optional().orElse("");
            if (!start && !"active".equals(current)) return null;
            var existing = jdbc.sql(CHANNEL.statement("LockCurrentChannelChatSessionBindingBySession", "session"))
                    .param("session", session).query(ChannelRouter::readRoute).single();
            if (!start) return existing;
            jdbc.sql(CHANNEL.statement("RetireChannelChatSessionBinding")).param("id", existing.id())
                    .param("history_end_message_id", target.message()).query((rs, i) -> true).single();
            next = existing.revision() + 1;
        }
        jdbc.sql("SELECT id FROM workspace WHERE id=? FOR KEY SHARE").param(row.workspace()).query(UUID.class).single();
        UUID id = UuidV7.next();
        UUID creator = target.group() ? row.installer() : sender;
        String title = TaskQueueService.truncateForSummary(body.strip().lines().findFirst().orElse(""), 80);
        jdbc.sql("""
                INSERT INTO chat_session(id,workspace_id,agent_id,creator_id,title,runtime_id)
                SELECT ?,workspace_id,id,?,?,runtime_id FROM agent WHERE id=? AND workspace_id=?
                """).params(id, creator, title, row.agent(), row.workspace()).update();
        var config = ChannelCryptoSupport.JSON.createObjectNode();
        if ("weixin".equals(row.platform())) config.put("bot_id", row.app()).put("user_id", target.sender());
        else if ("dingtalk".equals(row.platform())) {
            config.put("conversation_id", target.chat()).put("conversation_type", target.group() ? "2" : "1");
            if (!target.group()) config.put("staff_id", target.sender());
        } else if ("slack".equals(row.platform())) config.put("channel_id", target.chat());
        else if ("telegram".equals(row.platform()) || !key.equals(target.chat())) config.put("chat_id", target.chat());
        var created = jdbc.sql(CHANNEL.statement("CreateChannelChatSessionBindingGeneration"))
                .param("chat_session_id", id).param("installation_id", row.id()).param("channel_type", row.platform())
                .param("channel_chat_id", key).param("chat_type", target.group() ? "group" : "p2p")
                .param("config", config.toString(), Types.OTHER).param("route_revision", next)
                .param("history_start_message_id", start ? target.message() : null, Types.VARCHAR)
                .param("history_boundary_pending", false).query(ChannelRouter::readRoute).single();
        WorkspaceEvent.publish(events, new WorkspaceEvent("chat:created", row.workspace(), "member", creator,
                Map.of("chat_session_id", id), creator));
        return created;
    }

    private static Route readRoute(java.sql.ResultSet rs, int index) throws java.sql.SQLException {
        return new Route(rs.getObject("id", UUID.class), rs.getObject("chat_session_id", UUID.class),
                rs.getLong("route_revision"), rs.getLong("context_revision"));
    }

    private Outcome drop(Installation row, Target target, String reason, String reply) {
        jdbc.sql(CHANNEL.statement("RecordChannelInboundDrop", "channel_type", "event_type", "drop_reason"))
                .param("installation_id", row.id()).param("channel_type", row.platform()).param("channel_chat_id", target.chat())
                .param("event_type", "message").param("channel_event_id", target.message()).param("channel_message_id", target.message())
                .param("drop_reason", reason).param("id", UuidV7.next()).update();
        return Outcome.answer(reply);
    }

    private String bindingPrompt(Installation row, Target target) {
        if (target.group()) return "Send this bot a private message to link your account.";
        String base = ChannelCryptoSupport.propOrDefault(env, "MULTICA_APP_URL",
                ChannelCryptoSupport.prop(env, "FRONTEND_ORIGIN")).replaceAll("/+$", "");
        if (base.isBlank() || "weixin".equals(row.platform())) return "";
        String token = ChannelCryptoSupport.randomHex(32);
        jdbc.sql("""
                INSERT INTO channel_binding_token(token_hash,workspace_id,installation_id,channel_type,channel_user_id,expires_at)
                VALUES (?,?,?,?,?,now()+interval '15 minutes')
                """).params(ChannelCryptoSupport.sha256Hex(token), row.workspace(), row.id(), row.platform(), target.sender()).update();
        String platform = "feishu".equals(row.platform()) ? "lark" : row.platform();
        return "Link your Multica account within 15 minutes:\n" + base + "/" + platform + "/bind?token=" + token;
    }

    private static String emptyNull(String value) { return value.isEmpty() ? null : value; }

    @Bean
    ReplicaJob channelChatRun() {
        return new ReplicaJob("channel_chat_run", Duration.ofSeconds(1), Duration.ofSeconds(1),
                Duration.ofSeconds(30), () -> dispatchDue(supervisor.getObject().ownedIds()));
    }

    void dispatchDue(Set<UUID> ids) throws InterruptedException {
        if (ids.isEmpty()) return;
        Batch after = cursor;
        // Page beyond denied or unavailable turns so they cannot starve later sessions on this replica.
        var due = jdbc.sql("""
                SELECT m.chat_session_id,COALESCE(m.channel_context_revision,1)
                FROM chat_message m JOIN channel_chat_session_binding b ON b.chat_session_id=m.chat_session_id
                JOIN chat_session c ON c.id=m.chat_session_id AND c.status='active'
                WHERE b.installation_id IN (:ids) AND %s
                  AND (:after::uuid IS NULL OR (m.chat_session_id,COALESCE(m.channel_context_revision,1))>(:after,:revision))
                GROUP BY m.chat_session_id,COALESCE(m.channel_context_revision,1)
                HAVING max(m.created_at) <= now()-interval '3 seconds'
                ORDER BY 1,2 LIMIT 128
                """.formatted(PENDING)).param("ids", ids).param("after", after == null ? null : after.session(), Types.OTHER)
                .param("revision", after == null ? 0L : after.revision())
                .query((rs, i) -> new Batch(rs.getObject(1, UUID.class), rs.getLong(2))).list();
        for (var batch : due) {
            if (Thread.interrupted()) throw new InterruptedException();
            cursor = batch;
            try {
                flush(batch.session(), batch.revision(), true);
            } catch (RuntimeException failure) {
                LOG.warn("Channel chat dispatch deferred ({})", failure.getClass().getSimpleName());
            }
        }
        if (due.size() < 128) cursor = null;
    }

    UUID flush(UUID session, long revision) {
        return flush(session, revision, false);
    }

    private UUID flush(UUID session, long revision, boolean debounce) {
        return tx.execute(status -> {
            record Chat(UUID workspace, UUID agent) {}
            var chat = jdbc.sql(CHAT.statement("LockChatSessionForEnqueue", "session")).param("session", session)
                    .query((rs, i) -> "active".equals(rs.getString("status"))
                            ? new Chat(rs.getObject("workspace_id", UUID.class), rs.getObject("agent_id", UUID.class)) : null)
                    .optional().orElse(null);
            if (chat == null) return null;
            // Same lock order as chat send: session, agent, channel binding, context generation.
            if (jdbc.sql("SELECT id FROM agent WHERE id=? AND workspace_id=? AND archived_at IS NULL AND runtime_id IS NOT NULL FOR UPDATE")
                    .params(chat.agent(), chat.workspace()).query(UUID.class).optional().isEmpty()) return null;
            var binding = jdbc.sql("""
                    SELECT b.* FROM channel_chat_session_binding b JOIN channel_installation i ON i.id=b.installation_id
                    WHERE b.chat_session_id=? AND i.status='active' AND i.workspace_id=? AND i.agent_id=? FOR UPDATE OF b
                    """).params(session, chat.workspace(), chat.agent()).query(ChannelRouter::readRoute).optional().orElse(null);
            if (binding == null) return null;
            record Generation(UUID sender, String channelSender, boolean fresh) {}
            var generation = jdbc.sql(CHANNEL.statement("LockChannelChatContextGenerationByRevision"))
                    .param("chat_session_id", session).param("revision", revision)
                    .query((rs, i) -> new Generation(rs.getObject("initiator_user_id", UUID.class),
                            rs.getString("last_sender_id"), rs.getBoolean("pending_fresh")))
                    .optional().orElse(null);
            if (generation == null || generation.sender() == null) return null;
            boolean pending = jdbc.sql("""
                    SELECT count(*)>0 AND (NOT ? OR max(m.created_at)<=now()-interval '3 seconds')
                    FROM chat_message m WHERE m.chat_session_id=? AND COALESCE(m.channel_context_revision,1)=? AND %s
                    """.formatted(PENDING)).params(debounce, session, revision).query(Boolean.class).single();
            if (!pending) return null;
            UUID sender = generation.sender();
            String email = jdbc.sql("""
                    SELECT u.email FROM "user" u
                    JOIN channel_user_binding ub ON ub.multica_user_id=u.id AND ub.workspace_id=?
                    JOIN channel_chat_session_binding b ON b.id=? AND b.installation_id=ub.installation_id
                    WHERE u.id=? AND ub.channel_user_id=?
                    """).params(chat.workspace(), binding.id(), sender, generation.channelSender()).query(String.class)
                    .optional().orElse(null);
            if (email == null || !accounts.allows(email) || AccountPolicy.disabled(sender.toString(), email)
                    || !access.memberMayInvokeAgent(chat.workspace(), sender, access.loadAgentInWorkspace(chat.workspace(), chat.agent()))) {
                return null;
            }
            Instant deadline = jdbc.sql(CHAT.statement("GetChannelMediaPendingUntil", "session"))
                    .param("session", session).param("channel_context_revision", revision)
                    .query(Timestamp.class).optional().map(Timestamp::toInstant).orElse(null);
            var task = tasks.enqueueChatTask(new ChatTaskEnqueueRequest(chat.workspace(), session, chat.agent(),
                    sender, 2, generation.fresh(), false, deadline, revision, null));
            jdbc.sql(CHANNEL.statement("CreateChannelTaskDeliveryFromSession")).param("chat_session_id", session)
                    .param("task_id", task.id()).param("context_revision", revision).query((rs, i) -> true).single();
            jdbc.sql(CHAT.statement("SetChatTaskInputOwnerSelf", "id")).param("id", task.id()).query((rs, i) -> true).single();
            int linked = jdbc.sql(CHAT.statement("LinkUnownedChannelChatMessagesToTask"))
                    .param("chat_session_id", session).param("task_id", task.id()).update();
            if (linked == 0) {
                status.setRollbackOnly();
                return null;
            }
            jdbc.sql(CHAT.statement("DeferChatTaskForSealedPendingMedia")).param("task_id", task.id())
                    .query((rs, i) -> true).optional();
            if (generation.fresh()) {
                for (String statement : List.of("ClearChannelChatContextPendingFresh", "ClearChannelChatSessionPendingFreshForRevision")) {
                    jdbc.sql(CHANNEL.statement(statement)).param("chat_session_id", session).param("revision", revision).update();
                }
            }
            return task.id();
        });
    }
}
