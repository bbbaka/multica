package ai.multica.server.agents;

import static ai.multica.server.agents.AgentMutationSupport.error;

import ai.multica.server.RequestJson;
import ai.multica.server.agents.SkillBundleParser.ArchiveParseException;
import ai.multica.server.agents.SkillBundleParser.ImportedSkill;
import ai.multica.server.agents.SkillImportService.DetectedSource;
import ai.multica.server.agents.SkillImportService.SkillNotRefreshableException;
import ai.multica.server.agents.SkillImportService.StoredSkillRow;
import ai.multica.server.agents.SsrfSafeHttpFetcher.ImportCapExceededException;
import ai.multica.server.agents.SsrfSafeHttpFetcher.ImportInputException;
import ai.multica.server.agents.SsrfSafeHttpFetcher.ImportSourceUnavailableException;
import ai.multica.server.agents.SsrfSafeHttpFetcher.ImportTimeoutException;
import ai.multica.server.agents.SsrfSafeHttpFetcher.SsrfBlockedException;
import ai.multica.server.auth.SessionTokens;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.auth.TaskPermission;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.WorkspaceAccess;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.Part;
import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.Locale;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.multipart.MultipartFile;
import org.springframework.web.multipart.MultipartHttpServletRequest;

/**
 * Native HTTP routes for {@code POST /api/skills/import} (ClawHub, GitHub,
 * {@code skills.sh}, direct HTTPS URLs, and {@code .skill}/{@code .zip} uploads)
 * and {@code POST /api/skills/{id}/refresh}.
 */
@RestController
@RequestMapping("/api/skills")
class SkillImportController {
    private final WorkspaceAccess workspaceAccess;
    private final SkillImportService importService;

    SkillImportController(WorkspaceAccess workspaceAccess, SkillImportService importService) {
        this.workspaceAccess = workspaceAccess;
        this.importService = importService;
    }

    private record ImportJsonInput(String url, String onConflict) {}

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/import")
    ResponseEntity<?> importSkill(HttpServletRequest request) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, "skills", "",
                ctx -> doImport(request, ctx));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/{id}/refresh")
    ResponseEntity<?> refreshSkill(HttpServletRequest request, @PathVariable String id) {
        UUID userId = (UUID) request.getAttribute(SessionTokens.USER_ID);
        return workspaceAccess.handle(request, userId, "skills", id,
                ctx -> doRefresh(request, ctx, id));
    }

    private ResponseEntity<?> doImport(HttpServletRequest request, ReadContext ctx) {
        TaskActor actor = TaskActor.from(request);
        if (isMultipartForm(request)) {
            return importFromArchive(request, ctx, actor);
        }

        ImportJsonInput body;
        try {
            body = RequestJson.read(request, ImportJsonInput.class);
        } catch (IOException e) {
            return error(400, "invalid request body");
        }
        if (body == null) {
            return error(400, "invalid request body");
        }

        String rawOnConflict = body.onConflict() == null ? "" : body.onConflict();
        if (!validOnConflict(rawOnConflict)) {
            return error(400, "on_conflict must be one of: fail, overwrite, rename, skip");
        }
        boolean structuredResult = !rawOnConflict.isEmpty();
        String strategy = structuredResult ? rawOnConflict : "fail";

        DetectedSource source;
        try {
            source = importService.detectImportSource(body.url());
        } catch (IllegalArgumentException e) {
            return error(400, e.getMessage());
        }

        Instant deadline = Instant.now().plus(SsrfSafeHttpFetcher.DEFAULT_IMPORT_TIMEOUT);
        ImportedSkill imported;
        try {
            imported = importService.fetchFromDetectedSource(source, deadline);
        } catch (ImportCapExceededException e) {
            return error(413, e.getMessage());
        } catch (ImportTimeoutException e) {
            return error(504, e.getMessage());
        } catch (ImportSourceUnavailableException e) {
            return error(503, e.getMessage());
        } catch (SsrfBlockedException e) {
            return error(400, e.getMessage());
        } catch (ImportInputException e) {
            return error(422, e.getMessage());
        } catch (IOException e) {
            return error(502, e.getMessage());
        }

        return importService.finishImport(ctx, actor, strategy, structuredResult, imported);
    }

    private ResponseEntity<?> importFromArchive(HttpServletRequest request, ReadContext ctx, TaskActor actor) {
        String onConflict = request.getParameter("on_conflict");
        if (onConflict == null) {
            onConflict = "";
        }
        if (!validOnConflict(onConflict)) {
            return error(400, "on_conflict must be one of: fail, overwrite, rename, skip");
        }
        String strategy = onConflict.isEmpty() ? "fail" : onConflict;

        byte[] archiveBytes;
        String filename = "";
        try {
            if (request instanceof MultipartHttpServletRequest multi) {
                MultipartFile mf = multi.getFile("file");
                if (mf == null) {
                    return error(400, "a skill archive file is required (form field \"file\")");
                }
                filename = mf.getOriginalFilename() == null ? "" : mf.getOriginalFilename();
                try (InputStream in = mf.getInputStream()) {
                    archiveBytes = SsrfSafeHttpFetcher.readBounded(in, SkillBundleParser.MAX_ARCHIVE_UPLOAD_BYTES);
                } catch (ImportCapExceededException tooLarge) {
                    return error(400, "invalid multipart upload or file exceeds the size limit");
                }
            } else {
                Part part;
                try {
                    part = request.getPart("file");
                } catch (ServletException | IllegalStateException e) {
                    return error(400, "invalid multipart upload or file exceeds the size limit");
                }
                if (part == null) {
                    return error(400, "a skill archive file is required (form field \"file\")");
                }
                filename = part.getSubmittedFileName() == null ? "" : part.getSubmittedFileName();
                try (InputStream in = part.getInputStream()) {
                    archiveBytes = SsrfSafeHttpFetcher.readBounded(in, SkillBundleParser.MAX_ARCHIVE_UPLOAD_BYTES);
                } catch (ImportCapExceededException tooLarge) {
                    return error(400, "invalid multipart upload or file exceeds the size limit");
                }
            }
        } catch (IOException e) {
            return error(400, "failed to read uploaded file");
        }

        ImportedSkill imported;
        try {
            imported = SkillBundleParser.parseArchive(archiveBytes, filename);
        } catch (ArchiveParseException e) {
            return error(400, e.getMessage());
        } catch (ImportCapExceededException e) {
            return error(413, e.getMessage());
        }

        return importService.finishImport(ctx, actor, strategy, true, imported);
    }

    private ResponseEntity<?> doRefresh(HttpServletRequest request, ReadContext ctx, String rawId) {
        TaskActor actor = TaskActor.from(request);
        UUID skillId = ReadContext.parseId(rawId);
        if (skillId == null) {
            return error(400, "invalid skill id");
        }

        StoredSkillRow skill = importService.loadSkill(ctx.workspaceId(), skillId, false);
        if (skill == null) {
            return error(404, "skill not found");
        }

        boolean isAdmin = AgentMutationSupport.isManager(ctx);
        boolean isCreator = AgentMutationSupport.requestRepresentsUser(ctx, actor, skill.createdBy());
        if (!isAdmin && !isCreator) {
            return error(403, "only the skill creator or a workspace admin can update this skill from its source");
        }

        Instant deadline = Instant.now().plus(SsrfSafeHttpFetcher.DEFAULT_IMPORT_TIMEOUT);
        ImportedSkill imported;
        try {
            imported = importService.fetchFromStoredOrigin(skill.configRaw(), deadline);
        } catch (SkillNotRefreshableException e) {
            return error(422, e.getMessage());
        } catch (ImportCapExceededException e) {
            return error(413, e.getMessage());
        } catch (ImportTimeoutException e) {
            return error(504, e.getMessage());
        } catch (ImportSourceUnavailableException e) {
            return error(503, e.getMessage());
        } catch (SsrfBlockedException e) {
            return error(400, e.getMessage());
        } catch (ImportInputException | IOException e) {
            return error(502, e.getMessage());
        }

        return importService.applyRefresh(ctx, actor, skill, imported);
    }

    private static boolean isMultipartForm(HttpServletRequest request) {
        String ct = request.getContentType();
        return ct != null && ct.toLowerCase(Locale.ROOT).startsWith("multipart/form-data");
    }

    private static boolean validOnConflict(String strategy) {
        return switch (strategy == null ? "" : strategy) {
            case "", "fail", "overwrite", "rename", "skip" -> true;
            default -> false;
        };
    }
}
