package ai.multica.server.reads;

import ai.multica.server.account.AvatarUrls;
import ai.multica.server.auth.TaskActor;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

@Service
class SquadReads {
    static final SqlcQueries SQL = SqlcQueries.load("squad.sql");
    private static final String GET = SQL.statement("GetSquadInWorkspace", "id", "workspace_id");
    private static final String LOCK = SQL.statement("LockSquadForUpdate", "id", "workspace_id");
    private static final String LIST = SQL.statement("ListSquads", "workspace_id");
    private static final String INVOLVED = SQL.statement("ListInvolvedSquadIDs");
    private static final String PREVIEWS = SQL.statement("ListSquadMemberPreviewRows", "workspace_id");
    private static final String PREVIEW = SQL.statement("ListSquadMemberPreviewRowsBySquad", "squad_id");
    private static final String MEMBERS = SQL.statement("ListSquadMembers", "squad_id");
    private final JdbcClient jdbc;
    private final AvatarUrls avatars;

    SquadReads(JdbcClient jdbc, AvatarUrls avatars) {
        this.jdbc = jdbc;
        this.avatars = avatars;
    }

    record Row(UUID id, UUID workspaceId, String name, String description, String instructions, String handoffMode,
               String avatarUrl, UUID leaderId, UUID creatorId, String createdAt, String updatedAt,
               String archivedAt, UUID archivedBy) {}
    record Preview(String memberType, UUID memberId, String role) {}
    record Squad(UUID id, UUID workspaceId, String name, String description, String instructions, String handoffMode,
                 String avatarUrl, UUID leaderId, UUID creatorId, String createdAt, String updatedAt,
                 String archivedAt, UUID archivedBy, int memberCount, List<Preview> memberPreview) {}
    record Member(UUID id, UUID squadId, String memberType, UUID memberId, String role, String createdAt) {}

    static final class Failure extends RuntimeException {
        final int status;
        Failure(int status, String message) {
            super(message);
            this.status = status;
        }
    }

    static UUID parse(String raw, String field) {
        UUID id = ReadContext.parseId(raw);
        if (id == null) {
            throw new Failure(400, "invalid " + field);
        }
        return id;
    }

    static Row row(ResultSet rs, int index) throws SQLException {
        return new Row(rs.getObject("id", UUID.class), rs.getObject("workspace_id", UUID.class), rs.getString("name"),
                rs.getString("description"), rs.getString("instructions"), rs.getString("handoff_mode"),
                rs.getString("avatar_url"), rs.getObject("leader_id", UUID.class), rs.getObject("creator_id", UUID.class),
                ReadContext.timestamp(rs.getTimestamp("created_at")), ReadContext.timestamp(rs.getTimestamp("updated_at")),
                ReadContext.timestamp(rs.getTimestamp("archived_at")), rs.getObject("archived_by", UUID.class));
    }

    static Member member(ResultSet rs, int index) throws SQLException {
        return new Member(rs.getObject("id", UUID.class), rs.getObject("squad_id", UUID.class),
                rs.getString("member_type"), rs.getObject("member_id", UUID.class), rs.getString("role"),
                ReadContext.timestamp(rs.getTimestamp("created_at")));
    }

    private static final class Summary {
        private int count;
        private final List<Preview> preview = new ArrayList<>(3);

        void add(ResultSet rs) throws SQLException {
            count++;
            if (count <= 3) {
                preview.add(new Preview(rs.getString("member_type"), rs.getObject("member_id", UUID.class),
                        rs.getString("role")));
            }
        }
    }

    private Squad response(Row row, Summary summary) {
        return new Squad(row.id(), row.workspaceId(), row.name(), row.description(), row.instructions(),
                row.handoffMode(), avatars.resolve(row.avatarUrl()), row.leaderId(), row.creatorId(), row.createdAt(),
                row.updatedAt(), row.archivedAt(), row.archivedBy(), summary == null ? 0 : summary.count,
                summary == null ? List.of() : summary.count == 0 ? null : List.copyOf(summary.preview));
    }

    List<Squad> list(ReadContext ctx) {
        if ("guest".equals(ctx.role())) {
            return List.of();
        }
        var rows = jdbc.sql(LIST).param("workspace_id", ctx.workspaceId()).query(SquadReads::row).list();
        var summaries = new HashMap<UUID, Summary>();
        try {
            jdbc.sql(PREVIEWS).param("workspace_id", ctx.workspaceId()).query(rs -> {
                summaries.computeIfAbsent(rs.getObject("squad_id", UUID.class), ignored -> new Summary()).add(rs);
            });
        } catch (DataAccessException e) {
            throw new Failure(500, "failed to list squad member preview");
        }
        return rows.stream().map(row -> response(row, summaries.get(row.id()))).toList();
    }

    Map<String, List<UUID>> involved(ReadContext ctx) {
        return Map.of("squad_ids", "guest".equals(ctx.role()) ? List.of()
                : jdbc.sql(INVOLVED).param("workspace_id", ctx.workspaceId()).param("user_id", ctx.userId())
                        .query(UUID.class).list());
    }

    Row load(ReadContext ctx, boolean lock) {
        UUID id = parse(ctx.id(), "squad id");
        return jdbc.sql(lock ? LOCK : GET).param("id", id).param("workspace_id", ctx.workspaceId())
                .query(SquadReads::row).optional().orElseThrow(() -> new Failure(404, "squad not found"));
    }

    static boolean admin(ReadContext ctx) {
        return "owner".equals(ctx.role()) || "admin".equals(ctx.role());
    }

    Row managed(ReadContext ctx, TaskActor task, boolean lock) {
        var squad = load(ctx, lock);
        // A workspace operation uses the runtime owner's identity. Only a run triggered by
        // that person on their own (or an unowned) agent can act as the squad's creator.
        var creator = squad.creatorId();
        if (!admin(ctx) && (!creator.equals(ctx.userId()) || (task != null &&
                (!creator.equals(task.userId()) || !creator.equals(task.originatorId())
                        || (task.agentOwnerId() != null && !creator.equals(task.agentOwnerId())))))) {
            throw new Failure(403, "insufficient permissions");
        }
        return squad;
    }

    Squad detail(Row row) {
        var summary = new Summary();
        try {
            jdbc.sql(PREVIEW).param("squad_id", row.id()).query(summary::add);
        } catch (DataAccessException e) {
            throw new Failure(500, "failed to load squad member preview");
        }
        return response(row, summary);
    }

    List<Member> members(Row row) {
        return jdbc.sql(MEMBERS).param("squad_id", row.id()).query(SquadReads::member).list();
    }
}
