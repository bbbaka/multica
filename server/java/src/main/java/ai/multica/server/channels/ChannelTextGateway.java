package ai.multica.server.channels;

import ai.multica.server.channels.ChannelProvider.Installation;
import ai.multica.server.channels.ChannelProvider.Target;
import java.io.IOException;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

@Service
final class ChannelTextGateway implements ChannelTextSender {
    private final JdbcClient jdbc;
    private final List<ChannelProvider> providers;

    ChannelTextGateway(JdbcClient jdbc, List<ChannelProvider> providers) {
        this.jdbc = jdbc;
        this.providers = providers;
    }

    @Override
    public Set<UUID> ownedWecomInstallations() {
        for (var provider : providers) {
            if (provider instanceof WecomProvider wecom) return wecom.ownedInstallations();
        }
        return Set.of();
    }

    @Override
    public boolean ownsConnection(UUID installationId) {
        for (var provider : providers) {
            if (provider instanceof WecomProvider wecom) return wecom.ownsConnection(installationId);
        }
        return false;
    }

    static Installation read(ResultSet rs) throws SQLException {
        try {
            return new Installation(rs.getObject("id", UUID.class), rs.getObject("workspace_id", UUID.class),
                    rs.getObject("agent_id", UUID.class), rs.getObject("installer_user_id", UUID.class),
                    rs.getString("channel_type"), ChannelCryptoSupport.JSON.readTree(rs.getString("config")));
        } catch (IOException invalid) {
            throw new SQLException("Invalid channel installation config");
        }
    }

    @Override
    public String send(UUID taskId, String body, String placeholderId) throws DeliveryException, InterruptedException {
        Route route = route(taskId);
        var sender = provider(route);
        if (sender instanceof WecomProvider wecom && (placeholderId == null || placeholderId.isEmpty())) {
            return wecom.sendTask(route.installation(), route.target(), taskId, body);
        }
        return sender.send(route.installation(), route.target(), body, placeholderId == null ? "" : placeholderId);
    }

    @Override
    public String sendAttachment(UUID taskId, UUID attachmentId, String filename, String contentType)
            throws DeliveryException, InterruptedException {
        Route route = route(taskId);
        return provider(route).sendAttachment(route.installation(), route.target(), attachmentId, filename, contentType);
    }

    private record Route(Installation installation, Target target) {}

    private Route route(UUID taskId) throws DeliveryException {
        var route = jdbc.sql("""
                SELECT i.*, d.chat_type, d.channel_message_id, d.channel_thread_id, d.channel_sender_id,
                       COALESCE(NULLIF(d.config->>'chat_id',''), NULLIF(d.config->>'channel_id',''), d.channel_chat_id) dest
                FROM channel_task_delivery d
                JOIN channel_chat_session_binding b ON b.id=d.binding_id AND b.route_revision=d.route_revision
                    AND b.installation_id=d.installation_id AND b.channel_chat_id=d.channel_chat_id
                JOIN agent_task_queue t ON t.id=d.task_id AND t.chat_session_id=b.chat_session_id
                JOIN channel_installation i ON i.id=d.installation_id AND i.channel_type=d.channel_type
                    AND i.agent_id=t.agent_id AND i.status='active'
                JOIN chat_session c ON c.id=b.chat_session_id AND c.workspace_id=i.workspace_id
                JOIN agent a ON a.id=i.agent_id AND a.workspace_id=i.workspace_id AND a.archived_at IS NULL
                JOIN workspace w ON w.id=i.workspace_id
                WHERE d.task_id=?
                  AND (d.channel_sender_id IS NULL OR EXISTS (
                    SELECT 1 FROM channel_user_binding ub
                    JOIN member m ON m.workspace_id=i.workspace_id AND m.user_id=ub.multica_user_id
                    WHERE ub.installation_id=i.id AND ub.workspace_id=i.workspace_id
                      AND ub.channel_user_id=d.channel_sender_id AND ub.multica_user_id=t.initiator_user_id))
                """).param(taskId).query((rs, i) -> new Route(read(rs),
                new Target(rs.getString("dest"), value(rs, "channel_thread_id"), value(rs, "channel_message_id"),
                        value(rs, "channel_sender_id"), "group".equals(rs.getString("chat_type")))))
                .optional().orElseThrow(() -> new DeliveryException(Kind.REJECTED));
        return route;
    }

    private ChannelProvider provider(Route route) throws DeliveryException {
        for (var provider : providers) {
            if (provider.platform().equals(route.installation().platform())) {
                return provider;
            }
        }
        throw new DeliveryException(Kind.REJECTED);
    }

    private static String value(ResultSet rs, String field) throws SQLException {
        return java.util.Objects.toString(rs.getString(field), "");
    }
}
