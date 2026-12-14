package ai.multica.server.reads;

import static ai.multica.server.reads.DocumentMutationAccess.SQL;
import static ai.multica.server.reads.DocumentMutationAccess.parse;
import static ai.multica.server.reads.DocumentMutationContent.MAX_CHARS;
import static java.nio.charset.StandardCharsets.UTF_8;

import ai.multica.server.GoJson;
import ai.multica.server.RequestJson;
import ai.multica.server.auth.TaskPermission;
import ai.multica.server.reads.DocumentMutationAccess.Failure;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.security.GeneralSecurityException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Base64;
import java.util.Map;
import java.util.UUID;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.core.env.Environment;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
class DocumentMutationTicket {
    private static final String STATE = SQL.statement("GetDocForCollab", "doc_id");
    private static final Base64.Encoder ENCODE = Base64.getUrlEncoder().withoutPadding();
    private final DocumentMutationAccess access;
    private final JdbcClient jdbc;
    private final DocumentMutationCollaboration collaboration;
    private final String secret;

    DocumentMutationTicket(DocumentMutationAccess access, JdbcClient jdbc, Environment env,
                           DocumentMutationCollaboration collaboration) {
        this.access = access;
        this.jdbc = jdbc;
        this.collaboration = collaboration;
        this.secret = collaboration.enabled() ? env.getProperty("COLLAB_SECRET", "").strip() : "";
    }

    private record Options(boolean state) {}
    private record Ticket(boolean enabled, String token, String document, String expiresAt,
                          @JsonInclude(JsonInclude.Include.NON_EMPTY) String state) {}

    @TaskPermission(TaskPermission.Mode.PREFER_TRIGGER_WRITE)
    @PostMapping("/api/docs/{id}/collab-ticket")
    ResponseEntity<?> ticket(HttpServletRequest request, @PathVariable String id) {
        // Revalidation compares revocation time against when the access check started.
        Instant checked = Instant.now();
        return access.write(request, id, "failed to load doc", author -> {
            var doc = access.lockDoc(author, parse(id, "doc id"));
            if (secret.isEmpty()) {
                return ResponseEntity.ok(Map.of("enabled", false));
            }
            if (DocumentMutationContent.size(doc.content()) > MAX_CHARS) {
                throw new Failure(409, Map.of("code", "doc_too_large_for_live",
                        "error", "the doc is longer than " + MAX_CHARS + " characters, so it is edited without live co-editing"));
            }
            String document = "doc:" + doc.id();
            String token = sign(secret, document, author.workspace().toString(), author.type(), author.id().toString(),
                    collaboration.actorName(author), checked);
            String state = wantsState(request) ? state(doc) : null;
            return ResponseEntity.ok(new Ticket(true, token, document,
                    checked.plusSeconds(300).truncatedTo(ChronoUnit.SECONDS).toString(), state));
        });
    }

    private static boolean wantsState(HttpServletRequest request) {
        try {
            var options = RequestJson.read(request, 1024, Options.class);
            return options != null && options.state();
        } catch (IOException e) {
            return false;
        }
    }

    private String state(DocReads.Doc doc) {
        return jdbc.sql(STATE).param("doc_id", doc.id()).query((rs, n) -> {
            if (!doc.workspaceId().equals(rs.getObject("workspace_id", UUID.class))
                    || !Long.valueOf(doc.revision()).equals(rs.getObject("ystate_revision", Long.class))) {
                return "";
            }
            byte[] state = rs.getBytes("ystate");
            if (state == null || state.length > (2 << 20)
                    || (state.length > (1 << 20) && state.length > 4L * doc.content().getBytes(UTF_8).length)) {
                return "";
            }
            return Base64.getEncoder().encodeToString(state);
        }).optional().orElse("");
    }

    static String sign(String secret, String document, String workspace, String type, String id, String name, Instant issued) {
        var data = JsonNodeFactory.instance.objectNode().put("d", document).put("w", workspace)
                .put("t", type).put("i", id).put("n", name).put("ro", false)
                .put("exp", issued.plusSeconds(300).getEpochSecond()).put("iat", issued.toEpochMilli());
        String payload = ENCODE.encodeToString(GoJson.htmlSafe(data.toString()).getBytes(UTF_8));
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret.getBytes(UTF_8), "HmacSHA256"));
            return payload + "." + ENCODE.encodeToString(mac.doFinal(payload.getBytes(UTF_8)));
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("Unable to sign the collaboration ticket", e);
        }
    }
}
