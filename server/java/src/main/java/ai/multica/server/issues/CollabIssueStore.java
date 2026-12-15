package ai.multica.server.issues;

import ai.multica.server.collab.CollabFailure;
import ai.multica.server.collab.CollabSnapshot;
import ai.multica.server.collab.CollabStore;
import ai.multica.server.collab.CollabStore.Contributor;
import ai.multica.server.events.MentionParser;
import ai.multica.server.issues.IssueDomainProjection.IssueRow;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WakeupWrite;
import ai.multica.server.reads.WorkspaceEvent;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Service
public class CollabIssueStore {
    private static final SqlcQueries SQL = SqlcQueries.load("issue_description_collab.sql");
    private static final String GET = SQL.statement("GetIssueDescriptionForCollab", "id");
    private static final String LOCK = SQL.statement("LockIssueByIDForUpdate", "id");
    private static final String UPSERT = SQL.statement("UpsertIssueDescriptionCollabState");
    private static final String LINK = SQL.statement("LinkUnboundAttachmentsToIssue");
    private static final String ATTACHMENTS = SqlcQueries.load("attachment.sql")
            .statement("ListAttachmentsByIssue", "issue_id", "workspace_id");
    private static final Pattern DOWNLOAD = Pattern.compile("/api/attachments/([0-9a-fA-F-]{36})/download");
    private static final Pattern MARKER = Pattern.compile("<!-- multica:channel-media:([0-9a-fA-F-]{36}) -->");

    private final JdbcClient jdbc;
    private final IssueDomainProjection projection;
    private final IssueWriteService writes;
    private final IssueActorSupport actors;

    CollabIssueStore(JdbcClient jdbc, IssueDomainProjection projection, IssueWriteService writes, IssueActorSupport actors) {
        this.jdbc = jdbc;
        this.projection = projection;
        this.writes = writes;
        this.actors = actors;
    }

    public CollabSnapshot load(UUID id) {
        return jdbc.sql(GET).param("id", id).query((rs, i) -> CollabSnapshot.load(rs, false)).optional()
                .orElseThrow(() -> new CollabFailure(404, "issue not found"));
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public Map<String, Object> store(UUID id, CollabStore input) {
        var current = jdbc.sql(LOCK).param("id", id).query(projection::readIssueRow).optional()
                .orElseThrow(() -> new CollabFailure(404, "issue not found"));
        long revision = Objects.requireNonNullElse(current.descriptionRevision(), 0L);
        String previous = Objects.toString(current.description(), "");
        if (revision != input.baseRevision()) throw CollabFailure.conflict(revision, previous);

        List<String> mentions = List.of();
        String next = input.stateOnly() || previous.equals(input.content()) ? previous
                : preserveMediaMarkers(current, input.content());
        if (!previous.equals(next)) {
            int length = next.codePointCount(0, next.length());
            if (length > IssueApiException.ISSUE_DESCRIPTION_MAX_CHARS && length > previous.codePointCount(0, previous.length())) {
                throw CollabFailure.tooLong("description", IssueApiException.ISSUE_DESCRIPTION_MAX_CHARS, length);
            }
            var editors = input.eligible(jdbc, current.workspaceId());
            Contributor actor = editors.isEmpty() ? new Contributor("system", null) : editors.getFirst();
            WakeupWrite.bind(jdbc, actor.type(), actor.id(), actor.type().equals("agent") ? input.taskId() : null);
            var updated = writes.saveDescriptionInTx(current, next);
            revision = updated.descriptionRevision();
            int linked = linkAttachments(updated, editors);
            var extra = new LinkedHashMap<String, Object>();
            extra.put("description_seen_mentions", input.seenMentions());
            if (input.live()) extra.put("description_live_editors", editors);
            writes.publishDescriptionChange(current, updated, actor.type(), actor.id(), extra);
            if (linked > 0) {
                actors.publishRealtimeOnly(new WorkspaceEvent("issue_attachments:changed", current.workspaceId(),
                        actor.type(), actor.id(), Map.of("issue_id", id, "issue_revision", updated.revision()), null));
            }
            mentions = MentionParser.parse(next).stream().map(m -> m.type() + ":" + m.id()).toList();
        }
        jdbc.sql(UPSERT).param("issue_id", id).param("workspace_id", current.workspaceId())
                .param("ystate", input.state()).param("revision", revision).update();
        return Map.of("revision", revision, "mentions", mentions);
    }

    private int linkAttachments(IssueRow issue, List<Contributor> editors) {
        if (editors.isEmpty()) return 0;
        Object[] ids = DOWNLOAD.matcher(issue.description()).results().map(m -> ReadContext.parseId(m.group(1)))
                .filter(Objects::nonNull).distinct().toArray();
        if (ids.length == 0) return 0;
        var uploaders = editors.stream().map(Contributor::id).distinct().toArray();
        return jdbc.sql(LINK).param("issue_id", issue.id()).param("workspace_id", issue.workspaceId())
                .param("attachment_ids", new SqlArrayValue("uuid", ids))
                .param("uploader_ids", new SqlArrayValue("uuid", uploaders)).update();
    }

    // A live editor can drop an HTML comment while keeping the visible link.
    // Restore provenance only for retained links backed by an existing attachment.
    private String preserveMediaMarkers(IssueRow issue, String content) {
        if (issue.description() == null || !issue.description().contains("<!-- multica:channel-media:")) return content;
        var attached = new HashSet<>(jdbc.sql(ATTACHMENTS).param("issue_id", issue.id())
                .param("workspace_id", issue.workspaceId()).query((rs, i) -> rs.getObject("id", UUID.class)).list());
        var matches = MARKER.matcher(issue.description());
        while (matches.find()) {
            UUID id = ReadContext.parseId(matches.group(1));
            if (id == null || !attached.remove(id)) continue;
            String marker = "<!-- multica:channel-media:" + id + " -->";
            if (content.contains("/api/attachments/" + id + "/download") && !content.contains(marker)) {
                content += "\n\n" + marker;
            }
        }
        return content;
    }
}
