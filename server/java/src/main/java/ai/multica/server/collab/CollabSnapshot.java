package ai.multica.server.collab;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Objects;
import java.util.UUID;

public record CollabSnapshot(UUID workspaceId, String title, String content, long revision,
                             byte[] ystate, Long ystateRevision) {
    public static CollabSnapshot load(ResultSet row, boolean document) throws SQLException {
        byte[] state = row.getBytes("ystate");
        Long version = row.getObject("ystate_revision", Long.class);
        return new CollabSnapshot(row.getObject("workspace_id", UUID.class),
                document ? row.getString("title") : "",
                Objects.toString(row.getString(document ? "content" : "description"), ""),
                row.getLong(document ? "revision" : "description_revision"),
                version == null ? null : state, state == null ? null : version);
    }
}
