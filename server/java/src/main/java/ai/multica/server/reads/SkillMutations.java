package ai.multica.server.reads;

import static ai.multica.server.reads.SkillLibrary.LABELS;
import static ai.multica.server.reads.SkillLibrary.SKILLS;
import static ai.multica.server.reads.SkillLibrary.clean;
import static ai.multica.server.reads.SkillLibrary.parse;

import ai.multica.server.auth.TaskActor;
import ai.multica.server.reads.SkillLibrary.Failure;
import ai.multica.server.reads.SkillLibrary.File;
import ai.multica.server.reads.SkillLibrary.Skill;
import ai.multica.server.reads.SkillLibrary.SnapshotFile;
import com.fasterxml.jackson.databind.JsonNode;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

@Service
class SkillMutations {
    private static final String CREATE = SKILLS.statement("CreateSkill", "workspace", "name", "description", "content", "config", "creator");
    private static final String UPDATE = SKILLS.statement("UpdateSkill", "id");
    private static final String TOUCH = SKILLS.statement("TouchSkill", "skill_id", "workspace_id");
    private static final String DELETE = SKILLS.statement("DeleteSkill", "skill_id", "workspace_id");
    private static final String GET_FILE = SKILLS.statement("GetSkillFile", "id");
    private static final String UPSERT = SKILLS.statement("UpsertSkillFile", "skill", "path", "content");
    private static final String REMOVE = SKILLS.statement("DeleteSkillFile", "id");
    private static final String CLEAR = SKILLS.statement("DeleteSkillFilesBySkill", "id");
    private static final String GET_LABEL = LABELS.statement("GetLabel", "label", "workspace");
    private static final String ATTACH = LABELS.statement("AttachLabelToSkill");
    private static final String DETACH = LABELS.statement("DetachLabelFromSkill");
    private static final String CLEAR_LABELS = LABELS.statement("DeleteSkillLabelAssignmentsBySkill", "id");

    record Create(String name, String description, String content, JsonNode config, List<SnapshotFile> files) {}
    record Update(String name, String description, String content, JsonNode config, List<SnapshotFile> files, Long baseRevision) {}
    record Upload(String path, String content, Long baseRevision) {}
    record Label(String labelId) {}

    private final JdbcClient jdbc;
    private final SkillLibrary library;
    private final SkillSnapshots versions;
    private final ApplicationEventPublisher events;

    SkillMutations(JdbcClient jdbc, SkillLibrary library, SkillSnapshots versions, ApplicationEventPublisher events) {
        this.jdbc = jdbc;
        this.library = library;
        this.versions = versions;
        this.events = events;
    }

    Skill lock(ReadContext ctx, TaskActor actor) {
        var skill = library.load(ctx, true);
        requireManager(ctx, actor, skill);
        return skill;
    }

    void requireManager(ReadContext ctx, TaskActor actor, Skill skill) {
        UUID viewer = AgentStatsPrivacy.privateViewer(ctx, actor);
        if (!"owner".equals(ctx.role()) && !"admin".equals(ctx.role())
                && (viewer == null || !viewer.equals(skill.creator()))) {
            throw new Failure(403, "only the skill creator can manage this skill");
        }
    }

    ResponseEntity<?> create(ReadContext ctx, TaskActor actor, Create body) {
        if (body.name() == null || body.name().isEmpty()) throw new Failure(400, "name is required");
        SkillSnapshots.validatePaths(body.files());
        SkillSnapshots.budget(body.content(), body.files());
        var skill = jdbc.sql(CREATE).param("workspace", ctx.workspaceId()).param("name", clean(body.name()))
                .param("description", clean(body.description())).param("content", clean(body.content()))
                .param("config", config(body.config(), "{}"), Types.OTHER).param("creator", ctx.userId())
                .query(library::skill).single();
        var files = saveFiles(skill.id(), body.files());
        versions.append(skill, "create", ctx.userId(), null);
        publish(ctx, actor, "skill:created", skill);
        return ResponseEntity.status(201).body(library.detail(skill, files));
    }

    ResponseEntity<?> update(ReadContext ctx, TaskActor actor, Skill before, Update body) {
        if ("".equals(body.name())) throw new Failure(400, "name is required");
        SkillSnapshots.validatePaths(body.files());
        versions.baseline(before, body.baseRevision());
        var after = edit(before.id(), body.name(), body.description(), body.content(), body.config());
        List<File> files;
        if (body.files() == null) {
            files = library.files(after.id());
        } else {
            jdbc.sql(CLEAR).param("id", after.id()).update();
            files = saveFiles(after.id(), body.files());
        }
        if (body.content() != null || body.files() != null) {
            SkillSnapshots.budget(after.content(), SkillSnapshots.snapshot(files));
        }
        versions.append(after, "update", ctx.userId(), null);
        publish(ctx, actor, "skill:updated", after);
        return ResponseEntity.ok(library.detail(after, files));
    }

    ResponseEntity<?> restore(ReadContext ctx, TaskActor actor, Skill before, String number) {
        if (before.plugin()) throw new Failure(422, "plugin skills do not keep version history");
        versions.baseline(before, null);
        var version = library.version(before, number);
        String name = version.header().name();
        Skill after;
        try {
            after = edit(before.id(), name, version.description(), version.content(), null);
        } catch (DuplicateKeyException e) {
            throw new Failure(409, "another skill in this workspace already uses the name \"" + name + "\"");
        }
        jdbc.sql(CLEAR).param("id", after.id()).update();
        var files = saveFiles(after.id(), version.files());
        versions.append(after, "restore", ctx.userId(), version.header().version());
        publish(ctx, actor, "skill:updated", after);
        return ResponseEntity.ok(library.detail(after, files));
    }

    ResponseEntity<?> delete(ReadContext ctx, TaskActor actor, Skill skill) {
        jdbc.sql(CLEAR_LABELS).param("id", skill.id()).update();
        library.scoped(DELETE, skill).update();
        publish(ctx, actor, "skill:deleted", skill);
        return ResponseEntity.noContent().build();
    }

    ResponseEntity<?> upsert(ReadContext ctx, TaskActor actor, Skill skill, Upload upload) {
        if (!SkillSnapshots.safe(upload.path())) throw new Failure(400, "invalid file path");
        if (SkillSnapshots.reserved(upload.path())) {
            throw new Failure(400, "SKILL.md is reserved for the primary skill content");
        }
        var file = new SnapshotFile(upload.path(), upload.content());
        SkillSnapshots.budget("", List.of(file));
        versions.baseline(skill, upload.baseRevision());
        var after = library.scoped(TOUCH, skill).query(library::skill).single();
        var row = upsert(after.id(), file);
        SkillSnapshots.budget(after.content(), SkillSnapshots.snapshot(library.files(after.id())));
        versions.append(after, "update", ctx.userId(), null);
        publish(ctx, actor, "skill:updated", after);
        return ResponseEntity.ok(row);
    }

    ResponseEntity<?> removeFile(ReadContext ctx, TaskActor actor, Skill skill, String id, String raw) {
        UUID file = parse(id, "file id");
        var match = jdbc.sql(GET_FILE).param("id", file).query((rs, i) -> rs.getObject("skill_id", UUID.class)).optional();
        if (!skill.id().equals(match.orElse(null))) throw new Failure(404, "skill file not found");
        Long revision;
        try {
            revision = raw.isBlank() ? null : Long.valueOf(raw.strip());
        } catch (NumberFormatException e) {
            throw new Failure(400, "invalid base_revision");
        }
        versions.baseline(skill, revision);
        var after = library.scoped(TOUCH, skill).query(library::skill).single();
        jdbc.sql(REMOVE).param("id", file).update();
        versions.append(after, "update", ctx.userId(), null);
        publish(ctx, actor, "skill:updated", after);
        return ResponseEntity.noContent().build();
    }

    ResponseEntity<?> attach(ReadContext ctx, Skill skill, Label label) {
        if (label.labelId() == null || label.labelId().isEmpty()) throw new Failure(400, "label_id is required");
        UUID id = parse(label.labelId(), "label_id");
        var target = jdbc.sql(GET_LABEL).param("label", id).param("workspace", ctx.workspaceId())
                .query((rs, i) -> IssueDetailsProjection.label(rs)).optional()
                .filter(item -> "skill".equals(item.resourceType()))
                .orElseThrow(() -> new Failure(404, "skill label not found"));
        library.scoped(ATTACH, skill).param("label_id", id).update();
        WorkspaceEvent.publish(events, ctx, "label:updated", Map.of("label", target), null);
        return ResponseEntity.ok(library.labels(skill));
    }

    ResponseEntity<?> detach(ReadContext ctx, Skill skill, String label) {
        UUID id = parse(label, "label id");
        library.scoped(DETACH, skill).param("label_id", id).update();
        WorkspaceEvent.publish(events, ctx, "label:updated", Map.of("label_id", id, "resource_type", "skill"), null);
        return ResponseEntity.ok(library.labels(skill));
    }

    private Skill edit(UUID id, String name, String description, String content, JsonNode config) {
        return jdbc.sql(UPDATE).param("id", id).param("name", name == null ? null : clean(name), Types.VARCHAR)
                .param("description", description == null ? null : clean(description), Types.VARCHAR)
                .param("content", content == null ? null : clean(content), Types.VARCHAR)
                .param("config", config(config, null), Types.OTHER).query(library::skill).single();
    }

    private static String config(JsonNode input, String fallback) {
        return input == null || input.isNull() ? fallback : input.toString();
    }

    private List<File> saveFiles(UUID id, List<SnapshotFile> files) {
        var result = new ArrayList<File>();
        if (files != null) {
            for (var file : files) {
                if (file != null && SkillSnapshots.safe(file.path()) && !SkillSnapshots.reserved(file.path())) {
                    result.add(upsert(id, file));
                }
            }
        }
        return result;
    }

    private File upsert(UUID skill, SnapshotFile file) {
        return jdbc.sql(UPSERT).param("skill", skill).param("path", file.path()).param("content", file.content())
                .query(SkillLibrary::file).single();
    }

    private void publish(ReadContext ctx, TaskActor actor, String type, Skill skill) {
        Map<String, Object> payload = "skill:deleted".equals(type) ? Map.of("skill_id", skill.id())
                : Map.of("skill_id", skill.id(), "skill", skill.summary());
        WorkspaceEvent.publish(events, new WorkspaceEvent(type, ctx.workspaceId(), actor == null ? "member" : "agent",
                actor == null ? ctx.userId() : actor.agentId(), payload, null));
    }
}
