package ai.multica.server.mcpgateway;

import static ai.multica.server.mcpgateway.McpJson.text;

import ai.multica.server.UuidV7;
import ai.multica.server.auth.Authentication.McpPrincipal;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.MissingNode;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

@Component
class McpAudit {
    private static final Logger LOG = LoggerFactory.getLogger(McpAudit.class);
    private static final String INSERT = SqlcQueries.load("mcp_call_log.sql").statement("InsertMCPCallLog");
    private static final String SLUG = SqlcQueries.load("workspace.sql").statement("GetWorkspaceBySlug", "slug");
    private static final String MEMBER = SqlcQueries.load("member.sql")
            .statement("GetMemberByUserAndWorkspace", "user", "workspace");
    private static final Pattern SECRETS = Pattern.compile(
            "(?i)\\b(?:bearer\\s+[^\\s\"']+|(?:moa|mor|mul|mat|mocd|mocs)_[A-Za-z0-9._-]+)");
    private static final Pattern SPACES = Pattern.compile("(?U)[\\s\\p{Cc}]+");
    private final JdbcClient jdbc;

    McpAudit(DataSource source) {
        var template = new JdbcTemplate(source);
        template.setQueryTimeout(3);
        this.jdbc = JdbcClient.create(template);
    }

    static String summarize(String value, int max) {
        var cleaned = SPACES.matcher(Objects.toString(value, "")).replaceAll(" ").strip();
        return cleaned.codePointCount(0, cleaned.length()) <= max ? cleaned
                : cleaned.substring(0, cleaned.offsetByCodePoints(0, max)).strip() + "…";
    }

    static String client(McpPrincipal principal, String header) {
        String name = summarize(principal.name(), 60);
        if (!name.isEmpty()) {
            int split = name.indexOf(" · ");
            return split > 0 && !"oauth".equals(principal.authType()) ? name.substring(0, split) : name;
        }
        String product = header.strip().split("[ \\t]", 2)[0];
        int version = product.indexOf('/');
        if (version > 0) product = product.substring(0, version);
        return switch (product.toLowerCase(Locale.ROOT)) {
            case "", "mozilla", "curl", "wget", "go-http-client", "python-httpx", "python-requests",
                 "node", "undici", "axios", "fetch", "postmanruntime", "insomnia" -> "";
            case "claude-code", "claude_code", "claudecode" -> "Claude Code";
            case "claude-desktop", "claude_desktop" -> "Claude Desktop";
            case "claude.ai", "claude-ai" -> "Claude.ai";
            case "codex", "openai-codex", "codex-cli" -> "Codex";
            case "cursor", "cursor-ide", "cursor-agent" -> "Cursor";
            case "multica-cli-mcp" -> "Multica CLI";
            default -> summarize(product, 60);
        };
    }

    UUID deniedWorkspace(McpSession session, String selector) {
        var p = session.principal();
        if (p.workspaceId() != null) return p.workspaceId();
        try {
            for (String value : List.of(session.urlWorkspace(), selector, session.headerWorkspace())) {
                if (value.isBlank()) continue;
                UUID id = ReadContext.parseId(value.strip());
                if (id == null) {
                    id = jdbc.sql(SLUG).param("slug", value.strip())
                            .query((rs, n) -> rs.getObject("id", UUID.class)).optional().orElse(null);
                }
                if (id == null) continue;
                var role = jdbc.sql(MEMBER).param("user", p.userId()).param("workspace", id)
                        .query((rs, n) -> rs.getString("role")).optional();
                return role.isPresent() && !role.get().equals("guest") ? id : null;
            }
        } catch (DataAccessException ignored) {
            // A failed lookup must never attribute an attempt to a guessed workspace.
        }
        return null;
    }

    record Metadata(String type, String target, UUID issue, String identifier, String summary, String key) {
        static Metadata resource(String uri, String summary) {
            return new Metadata("resource", uri, null, "", summarize(summary, 160), "");
        }

        static Metadata tool(String name, JsonNode args, JsonNode result) {
            String type = switch (name) {
                case "add_comment" -> "comment";
                case "create_issue", "update_issue", "get_issue" -> "issue";
                case "create_doc", "edit_doc", "get_doc" -> "doc";
                case "get_project_context" -> "project";
                default -> "";
            };
            JsonNode entity = result == null ? MissingNode.getInstance() : result.path(type);
            String target = text(entity, "id");
            String identifier = "";
            UUID issue = null;
            String summary = "";
            if (type.equals("issue") || type.equals("comment")) {
                String ref = text(args, "issue").strip();
                issue = ReadContext.parseId(ref);
                if (issue == null) identifier = ref.toUpperCase(Locale.ROOT);
                if (type.equals("issue")) {
                    if (target.isEmpty() && issue != null) target = ref;
                    if (!target.isEmpty()) issue = ReadContext.parseId(target);
                    if (!text(entity, "identifier").isEmpty()) identifier = text(entity, "identifier");
                    summary = text(args, "title");
                } else {
                    if (!text(entity, "issue_id").isEmpty()) issue = ReadContext.parseId(text(entity, "issue_id"));
                    summary = text(args, "content");
                }
            } else if (type.equals("doc")) {
                if (target.isEmpty()) target = text(args, "doc_id").strip();
                summary = text(args, "title");
            } else if (type.equals("project")) {
                summary = text(args, "project");
            } else if (name.equals("search")) {
                summary = text(args, "query");
            } else if (name.equals("list_docs") && !text(args, "scope").isBlank()) {
                summary = "scope=" + text(args, "scope").strip();
            } else if (name.equals("list_issues")) {
                var parts = new ArrayList<String>();
                for (String field : List.of("status", "priority")) {
                    if (!text(args, field).isBlank()) parts.add(field + "=" + text(args, field).strip());
                }
                if (result != null) parts.add(result.path("issues").size() + " issues");
                summary = String.join(" · ", parts);
            }
            if (!text(entity, "title").isEmpty()) summary = text(entity, "title");
            return new Metadata(type, target, issue, identifier, summarize(summary, 160),
                    summarize(text(args, "idempotency_key"), 60));
        }
    }

    void log(McpSession session, UUID workspace, String tool, String action, String status,
             String error, long start, Metadata meta) {
        var p = session.principal();
        String name = summarize(p.name(), 60);
        try {
            jdbc.sql(INSERT).param("id", UuidV7.next())
                    .param("workspace_id", workspace != null ? workspace : p.workspaceId())
                    .param("user_id", p.userId()).param("auth_type", p.authType())
                    .param("token_id", p.tokenId()).param("grant_id", p.grantId())
                    .param("token_name", name.isEmpty() ? session.client() : name)
                    .param("token_prefix", p.tokenPrefix()).param("client_name", session.client())
                    .param("tool_name", tool).param("action_kind", action).param("status", status)
                    .param("error_message", summarize(SECRETS.matcher(error).replaceAll("[redacted]"), 400))
                    .param("duration_ms", (int) TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start))
                    .param("target_type", meta.type()).param("target_id", meta.target())
                    .param("issue_id", meta.issue()).param("issue_identifier", meta.identifier())
                    .param("summary", meta.summary()).param("idempotency_key", meta.key())
                    .query((rs, n) -> rs.getObject("id", UUID.class)).single();
        } catch (DataAccessException e) {
            LOG.warn("Unable to record MCP call for user {} ({})", p.userId(), e.getClass().getSimpleName());
        }
    }
}
