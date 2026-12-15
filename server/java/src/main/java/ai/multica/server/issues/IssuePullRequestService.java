package ai.multica.server.issues;

import ai.multica.server.channels.GitHubSnapshotRefresh;
import ai.multica.server.issues.IssueActorSupport.Actor;
import ai.multica.server.issues.IssueDomainProjection.IssueRow;
import ai.multica.server.issues.IssueWakeupSupport.CancelledWakeupTask;
import ai.multica.server.reads.ReadContext;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.reads.WorkspaceEvent;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.net.URI;
import java.sql.Array;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Implements workspace PR summaries ({@code GET /api/issues/pull-requests}), per-issue PR listing,
 * manual link/unlink, PR auto-complete configuration, and PR merge auto-completion.
 */
@Service
class IssuePullRequestService {
    private static final Duration SNAPSHOT_STALE_THRESHOLD = Duration.ofMinutes(30);
    private static final Pattern PR_URL_PATTERN = Pattern.compile(
            "^(https?://[^/?#]+/.+?/(?:pull|pulls|merge_requests)/\\d+)(?:[/?#].*)?$",
            Pattern.CASE_INSENSITIVE);

    private static final SqlcQueries GITHUB_SQL = SqlcQueries.load("github.sql");
    private static final SqlcQueries VCS_SQL = SqlcQueries.load("vcs.sql");
    private static final SqlcQueries PR_AUTO_SQL = SqlcQueries.load("pr_automation.sql");

    private static final String LIST_PR_SUMMARIES = GITHUB_SQL.statement("ListIssuePullRequestSummaries");
    private static final String LIST_PRS_BY_ISSUE = GITHUB_SQL.statement("ListPullRequestsByIssue");
    private static final String LINK_PR_MANUALLY =
            GITHUB_SQL.statement("LinkIssueToPullRequestManually", "issue_id", "pull_request_id");
    private static final String LIST_VCS_PRS_BY_ISSUE = VCS_SQL.statement("ListVCSPullRequestsByIssue", "issue_id");
    private static final String LINK_VCS_PR_MANUALLY =
            VCS_SQL.statement("LinkIssueToVCSPullRequestManually", "issue_id", "pull_request_id");
    private static final String GET_PR_AUTO_DISABLED =
            PR_AUTO_SQL.statement("GetIssuePRAutoCompleteDisabled", "issue_id");
    private static final String SET_PR_AUTO_DISABLED = PR_AUTO_SQL.statement(
            "SetIssuePRAutoCompleteDisabled",
            "issue_id",
            "workspace_id",
            "auto_complete_disabled",
            "updated_by_type",
            "updated_by_id");
    private static final String EXCLUDE_PR = PR_AUTO_SQL.statement(
            "ExcludePullRequestFromIssue",
            "issue_id",
            "pull_request_id",
            "workspace_id",
            "excluded_by_type",
            "excluded_by_id");
    private static final String DELETE_PR_EXCLUSION =
            PR_AUTO_SQL.statement("DeletePullRequestExclusion", "issue_id", "pull_request_id");
    private static final String LIST_LINKED_PR_STATES =
            PR_AUTO_SQL.statement("ListIssueLinkedPullRequestStates", "issue_id");
    private static final String MOVE_ISSUE_FROM_PRS =
            PR_AUTO_SQL.statement("MoveIssueFromPullRequests", "id", "workspace_id");

    private final JdbcClient jdbc;
    private final TransactionTemplate transactions;
    private final ObjectMapper json;
    private final IssueActorSupport actors;
    private final IssueDomainProjection projection;
    private final IssueWorkflowSupport workflows;
    private final IssueWakeupSupport wakeups;
    private final GitHubSnapshotRefresh snapshots;
    private final boolean vcsEnabled;

    IssuePullRequestService(
            JdbcClient jdbc,
            TransactionTemplate transactions,
            ObjectMapper json,
            IssueActorSupport actors,
            IssueDomainProjection projection,
            IssueWorkflowSupport workflows,
            IssueWakeupSupport wakeups,
            GitHubSnapshotRefresh snapshots,
            Environment env) {
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.json = json;
        this.actors = actors;
        this.projection = projection;
        this.workflows = workflows;
        this.wakeups = wakeups;
        this.snapshots = snapshots;
        this.vcsEnabled = "true".equalsIgnoreCase(env.getProperty("MULTICA_VCS_INTEGRATION_ENABLED", "").strip());
    }

    record IssuePullRequestSummaryView(
            String issueId,
            String id,
            String provider,
            String repoOwner,
            String repoName,
            int number,
            String title,
            String state,
            String htmlUrl) {}

    record PullRequestCardView(
            String id,
            String provider,
            String workspaceId,
            String repoOwner,
            String repoName,
            int number,
            String title,
            String state,
            String htmlUrl,
            String branch,
            String authorLogin,
            String authorAvatarUrl,
            String mergedAt,
            String closedAt,
            String prCreatedAt,
            String prUpdatedAt,
            String mergeableState,
            @JsonInclude(JsonInclude.Include.NON_NULL) Boolean snapshotAvailable,
            String mergeable,
            String mergeStateStatus,
            String checksRollup,
            String checksConclusion,
            long checksTotal,
            long checksPassed,
            long checksFailed,
            long checksRunning,
            long checksPending,
            List<String> failedCheckNames,
            String snapshotFetchedAt,
            boolean snapshotStale,
            long additions,
            long deletions,
            long changedFiles,
            @JsonInclude(JsonInclude.Include.NON_EMPTY) String linkSource) {}

    record PrAutoCompleteResponse(
            String state,
            List<String> pullRequestIds,
            boolean issueDisabled,
            boolean workspaceEnabled,
            String targetStatus) {}

    record PrAutoLinkResponse(boolean active, @JsonInclude(JsonInclude.Include.NON_EMPTY) String reason) {}

    record IssuePullRequestsEnvelope(
            List<PullRequestCardView> pullRequests,
            PrAutoCompleteResponse autoComplete,
            PrAutoLinkResponse autoLink) {}

    record LinkPullRequestInput(String url, String pullRequestId) {}

    record SetPrAutoCompleteInput(Boolean disabled) {}

    // =========================================================================
    // 1. GET /api/issues/pull-requests
    // =========================================================================

    List<IssuePullRequestSummaryView> listPullRequestSummaries(ReadContext ctx) {
        Object hiddenArr = ctx.hiddenProjectIds().isEmpty()
                ? null
                : new SqlArrayValue("uuid", ctx.hiddenProjectIds().toArray());
        return jdbc.sql(LIST_PR_SUMMARIES)
                .param("workspace_id", ctx.workspaceId())
                .param("hidden_project_ids", hiddenArr, Types.ARRAY)
                .query((rs, i) -> new IssuePullRequestSummaryView(
                        rs.getObject("issue_id", UUID.class).toString(),
                        rs.getObject("id", UUID.class).toString(),
                        rs.getString("provider"),
                        rs.getString("repo_owner"),
                        rs.getString("repo_name"),
                        rs.getInt("pr_number"),
                        rs.getString("title"),
                        rs.getString("state"),
                        rs.getString("html_url")))
                .list();
    }

    // =========================================================================
    // 2. GET /api/issues/{id}/pull-requests
    // =========================================================================

    IssuePullRequestsEnvelope listPullRequestsForIssue(ReadContext ctx, String issueKey) {
        IssueRow issue = projection.loadIssueOrThrow(ctx, issueKey);
        return buildIssuePullRequestsEnvelope(ctx, issue);
    }

    private IssuePullRequestsEnvelope buildIssuePullRequestsEnvelope(ReadContext ctx, IssueRow issue) {
        String prefix = projection.issuePrefix(issue.workspaceId());
        String identifier = prefix + "-" + issue.number();

        List<PullRequestCardView> cards = new ArrayList<>();
        cards.addAll(jdbc.sql(LIST_PRS_BY_ISSUE)
                .param("issue_id", issue.id())
                .query((rs, i) -> mapGitHubPrRow(rs, identifier))
                .list());
        cards.addAll(jdbc.sql(LIST_VCS_PRS_BY_ISSUE)
                .param("issue_id", issue.id())
                .query((rs, i) -> mapVcsPrRow(rs, identifier))
                .list());
        cards.sort(Comparator.comparing(PullRequestCardView::prCreatedAt, Comparator.nullsLast(Comparator.reverseOrder())));

        JsonNode settings = workspaceSettings(issue.workspaceId());
        AutoCompleteDecision decision = decideAutoComplete(issue, settings);
        PrAutoCompleteResponse autoComplete = new PrAutoCompleteResponse(
                decision.state(),
                decision.prs().stream().map(p -> p.id().toString()).toList(),
                decision.issueDisabled(),
                !decision.targetStatus().isEmpty(),
                decision.targetStatus().isEmpty() ? "none" : decision.targetStatus());

        PrAutoLinkResponse autoLink;
        try {
            autoLink = autoLinkStatus(issue.workspaceId(), settings);
        } catch (DataAccessException failure) {
            // Connection status is informational. The cards and decision remain usable.
            autoLink = null;
        }
        return new IssuePullRequestsEnvelope(cards, autoComplete, autoLink);
    }

    private PrAutoLinkResponse autoLinkStatus(UUID workspace, JsonNode settings) {
        if (vcsEnabled && jdbc.sql("SELECT EXISTS (SELECT 1 FROM vcs_connection WHERE workspace_id=?)")
                .param(workspace).query(Boolean.class).single()) {
            return new PrAutoLinkResponse(true, "");
        }
        if (!jdbc.sql("SELECT EXISTS (SELECT 1 FROM github_installation WHERE workspace_id=?)")
                .param(workspace).query(Boolean.class).single()) {
            return new PrAutoLinkResponse(false, "no_integration");
        }
        boolean enabled = settings.path("github_enabled").asBoolean(true)
                && settings.path("github_auto_link_prs_enabled").asBoolean(true);
        return new PrAutoLinkResponse(enabled, enabled ? "" : "disabled");
    }

    // =========================================================================
    // 3. POST /api/issues/{id}/pull-requests
    // =========================================================================

    IssuePullRequestsEnvelope linkPullRequest(
            HttpServletRequest request, ReadContext ctx, String issueKey) {
        IssueRow issue = projection.loadIssueOrThrow(ctx, issueKey);
        LinkPullRequestInput in = IssueJsonSupport.readBody(request, 16_384, LinkPullRequestInput.class);
        String rawUrl = in.url() == null ? "" : in.url().strip();
        String rawPrId = in.pullRequestId() == null ? "" : in.pullRequestId().strip();
        if (rawUrl.isEmpty() && rawPrId.isEmpty()) {
            throw IssueApiException.badRequest("url is required");
        }

        ResolvedPr pr = findPullRequestForLink(issue.workspaceId(), rawUrl, rawPrId);
        if (pr == null) {
            throw IssueApiException.notFound(
                    "pull request not found; it appears here once its repository is connected and the PR has been synced");
        }

        Actor actor = actors.resolveActor(request, ctx);
        int inserted = jdbc.sql(pr.github() ? LINK_PR_MANUALLY : LINK_VCS_PR_MANUALLY)
                .param("issue_id", issue.id())
                .param("pull_request_id", pr.id())
                .param("linked_by_id", actor.id(), Types.OTHER)
                .update();
        jdbc.sql(DELETE_PR_EXCLUSION)
                .param("issue_id", issue.id())
                .param("pull_request_id", pr.id())
                .update();

        if (inserted > 0) {
            actors.recordActivity(
                    issue.workspaceId(),
                    issue.id(),
                    actor.type(),
                    actor.id(),
                    "pr_linked",
                    pr.activityDetails());
            maybeAutoCompleteIssue(issue.workspaceId(), issue.id());
        }
        publishPullRequestsChanged(issue.workspaceId(), issue.id());
        IssueRow refreshed = projection.loadIssueOrThrow(ctx, issue.id().toString());
        return buildIssuePullRequestsEnvelope(ctx, refreshed);
    }

    // =========================================================================
    // 4. DELETE /api/issues/{id}/pull-requests/{prId}
    // =========================================================================

    IssuePullRequestsEnvelope unlinkPullRequest(
            HttpServletRequest request, ReadContext ctx, String issueKey, String prIdRaw) {
        IssueRow issue = projection.loadIssueOrThrow(ctx, issueKey);
        UUID prId = IssueJsonSupport.parseUuidOrBadRequest(prIdRaw, "pull request id");
        ResolvedPr pr = findPullRequestById(issue.workspaceId(), prId);
        if (pr == null) {
            throw IssueApiException.notFound("pull request not found");
        }

        Actor actor = actors.resolveActor(request, ctx);
        int deleted = transactions.execute(tx -> {
            int rows;
            if (pr.github()) {
                rows = jdbc.sql("DELETE FROM issue_pull_request WHERE issue_id = ? AND pull_request_id = ?")
                        .params(issue.id(), pr.id())
                        .update();
            } else {
                rows = jdbc.sql("DELETE FROM issue_vcs_pull_request WHERE issue_id = ? AND pull_request_id = ?")
                        .params(issue.id(), pr.id())
                        .update();
            }
            jdbc.sql(EXCLUDE_PR)
                    .param("issue_id", issue.id())
                    .param("pull_request_id", pr.id())
                    .param("workspace_id", issue.workspaceId())
                    .param("excluded_by_type", actor.type())
                    .param("excluded_by_id", actor.id(), Types.OTHER)
                    .update();
            return rows;
        });

        if (deleted > 0) {
            actors.recordActivity(
                    issue.workspaceId(),
                    issue.id(),
                    actor.type(),
                    actor.id(),
                    "pr_unlinked",
                    pr.activityDetails());
            maybeAutoCompleteIssue(issue.workspaceId(), issue.id());
        }
        publishPullRequestsChanged(issue.workspaceId(), issue.id());
        IssueRow refreshed = projection.loadIssueOrThrow(ctx, issue.id().toString());
        return buildIssuePullRequestsEnvelope(ctx, refreshed);
    }

    // =========================================================================
    // 5. PUT /api/issues/{id}/pr-auto-complete
    // =========================================================================

    IssuePullRequestsEnvelope setIssuePrAutoComplete(
            HttpServletRequest request, ReadContext ctx, String issueKey) {
        IssueRow issue = projection.loadIssueOrThrow(ctx, issueKey);
        byte[] raw = IssueJsonSupport.readBoundedBytes(
                request, 4_096, "request body too large; put long content in an attachment");
        if (raw.length == 0) {
            throw IssueApiException.badRequest("disabled is required");
        }
        SetPrAutoCompleteInput in;
        try {
            in = IssueJsonSupport.STRICT_MAPPER.readerFor(SetPrAutoCompleteInput.class).readValue(raw);
        } catch (IOException e) {
            throw IssueApiException.badRequest("disabled is required");
        }
        if (in == null || in.disabled() == null) {
            throw IssueApiException.badRequest("disabled is required");
        }
        Actor actor = actors.resolveActor(request, ctx);

        boolean before = Boolean.TRUE.equals(jdbc.sql(GET_PR_AUTO_DISABLED)
                .param("issue_id", issue.id())
                .query(Boolean.class)
                .single());
        jdbc.sql(SET_PR_AUTO_DISABLED)
                .param("issue_id", issue.id())
                .param("workspace_id", issue.workspaceId())
                .param("auto_complete_disabled", in.disabled())
                .param("updated_by_type", actor.type())
                .param("updated_by_id", actor.id(), Types.OTHER)
                .update();

        if (before != in.disabled()) {
            actors.recordActivity(
                    issue.workspaceId(),
                    issue.id(),
                    actor.type(),
                    actor.id(),
                    "pr_auto_complete_changed",
                    Map.of("disabled", in.disabled()));
        }
        publishPullRequestsChanged(issue.workspaceId(), issue.id());
        return buildIssuePullRequestsEnvelope(ctx, issue);
    }

    // =========================================================================
    // PR Auto-Complete Evaluation & Helpers
    // =========================================================================

    private record LinkedPrState(UUID id, String provider, int number, String state) {}

    private record AutoCompleteDecision(
            String state, String targetStatus, List<LinkedPrState> prs, boolean issueDisabled) {}

    void maybeAutoCompleteIssue(UUID workspaceId, UUID issueId) {
        IssueRow issue = projection.loadRawIssueInWorkspace(workspaceId, issueId);
        if (issue == null) {
            return;
        }
        AutoCompleteDecision d = decideAutoComplete(issue, workspaceSettings(issue.workspaceId()));
        if (!"all_merged".equals(d.state()) || d.targetStatus().isEmpty()) {
            return;
        }

        record MovedTx(IssueRow updated, List<CancelledWakeupTask> cancelled) {}
        MovedTx moved = transactions.execute(tx -> {
            IssueRow updated = jdbc.sql(MOVE_ISSUE_FROM_PRS)
                    .param("id", issue.id())
                    .param("workspace_id", workspaceId)
                    .param("target_status", d.targetStatus())
                    .param("expected_status", issue.status())
                    .query(projection::readIssueRow)
                    .optional()
                    .orElse(null);
            if (updated == null) {
                return null;
            }
            List<CancelledWakeupTask> cancelled =
                    wakeups.stopClosedIssueWakeupsInTx(workspaceId, updated.id(), updated.status());
            return new MovedTx(updated, cancelled);
        });
        if (moved == null) {
            return;
        }

        wakeups.broadcastCancelledWakeupTasksPostCommit(workspaceId, moved.cancelled());
        if (moved.updated().parentIssueId() != null) {
            wakeups.processChildEventsPostCommit(workspaceId, moved.updated().parentIssueId());
        }

        String prNumbers = d.prs().stream()
                .map(p -> "#" + p.number())
                .collect(Collectors.joining(", "));
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("issue", projection.projectIssueUnfiltered(workspaceId, moved.updated()));
        payload.put("status_changed", true);
        payload.put("prev_status", issue.status());
        payload.put("creator_type", issue.creatorType());
        payload.put("creator_id", issue.creatorId() == null ? "" : issue.creatorId().toString());
        payload.put("source", "pr_automation");
        payload.put("pull_requests", prNumbers);
        UUID prevDup = issue.activeDuplicateTarget();
        UUID nextDup = moved.updated().activeDuplicateTarget();
        payload.put("duplicate_of_issue_id", nextDup == null ? null : nextDup.toString());
        payload.put("prev_duplicate_of_issue_id", prevDup == null ? null : prevDup.toString());

        actors.publishDomainEvent(
                new WorkspaceEvent("issue:updated", workspaceId, "system", null, payload, null));
    }

    private AutoCompleteDecision decideAutoComplete(IssueRow issue, JsonNode settings) {
        boolean issueDisabled = Boolean.TRUE.equals(jdbc.sql(GET_PR_AUTO_DISABLED)
                .param("issue_id", issue.id())
                .query(Boolean.class)
                .single());
        String target = resolveWorkspacePrMergeStatus(issue.workspaceId(), settings);

        List<LinkedPrState> linked = jdbc.sql(LIST_LINKED_PR_STATES)
                .param("issue_id", issue.id())
                .query((rs, i) -> new LinkedPrState(
                        rs.getObject("id", UUID.class),
                        rs.getString("provider"),
                        rs.getInt("pr_number"),
                        rs.getString("state")))
                .list();

        if (linked.isEmpty()) {
            return new AutoCompleteDecision("none", target, List.of(), issueDisabled);
        }
        if (workflows.isTerminalStatus(issue.workspaceId(), issue.status())) {
            return new AutoCompleteDecision("terminal", target, List.of(), issueDisabled);
        }
        if (issue.triageState() != null) {
            return new AutoCompleteDecision("triage", target, List.of(), issueDisabled);
        }
        if (target.isEmpty()) {
            return new AutoCompleteDecision("workspace_disabled", "", List.of(), issueDisabled);
        }
        if (issueDisabled) {
            return new AutoCompleteDecision("issue_disabled", target, List.of(), true);
        }

        var wf = issue.projectId() == null ? null : workflows.loadProjectWorkflow(issue.workspaceId(), issue.projectId());
        if (wf != null && !wf.hasStatus(target)) {
            return new AutoCompleteDecision("not_in_workflow", target, List.of(), false);
        }
        if (target.equals(issue.status())) {
            return new AutoCompleteDecision("at_target", target, List.of(), false);
        }

        List<LinkedPrState> waiting = new ArrayList<>();
        List<LinkedPrState> closedUnmerged = new ArrayList<>();
        for (LinkedPrState pr : linked) {
            if ("open".equals(pr.state()) || "draft".equals(pr.state())) {
                waiting.add(pr);
            } else if ("closed".equals(pr.state())) {
                closedUnmerged.add(pr);
            }
        }
        if (!waiting.isEmpty()) {
            return new AutoCompleteDecision("waiting", target, waiting, false);
        }
        if (!closedUnmerged.isEmpty()) {
            return new AutoCompleteDecision("not_merged", target, closedUnmerged, false);
        }
        return new AutoCompleteDecision("all_merged", target, linked, false);
    }

    private JsonNode workspaceSettings(UUID workspaceId) {
        String raw = jdbc.sql("SELECT settings::text FROM workspace WHERE id = ?")
                .param(workspaceId).query(String.class).optional().orElse("{}");
        try {
            return json.readTree(raw);
        } catch (JsonProcessingException ignored) {
            return json.createObjectNode();
        }
    }

    private String resolveWorkspacePrMergeStatus(UUID workspaceId, JsonNode settings) {
        if (!settings.hasNonNull("pr_merge_status")) {
            JsonNode legacy = settings.get("pr_auto_complete_enabled");
            return legacy == null || legacy.isNull() || legacy.booleanValue() ? "done" : "";
        }
        String key = settings.path("pr_merge_status").asText("").strip().toLowerCase(Locale.ROOT);
        if (key.isEmpty() || key.equals("none") || key.equals("blocked")) return "";
        if (IssueWorkflowSupport.CANONICAL_STATUSES.contains(key)) {
            return Set.of("done", "in_progress", "in_review").contains(key) ? key : "";
        }
        // Settings store stable keys. A display name must not silently select a different status.
        var status = workflows.loadStatusCatalog(workspaceId, false).get(key);
        if (status == null || status.archived()) return "";
        return Set.of("started", "done").contains(status.category()) ? key : "";
    }

    private record ResolvedPr(
            UUID id, String provider, int number, String repoOwner, String repoName, String url, boolean github) {
        Map<String, Object> activityDetails() {
            Map<String, Object> d = new LinkedHashMap<>();
            d.put("pr_number", Integer.toString(number));
            d.put("repo_owner", repoOwner);
            d.put("repo_name", repoName);
            if (url != null && !url.isEmpty()) {
                d.put("url", url);
            }
            return d;
        }
    }

    private ResolvedPr findPullRequestForLink(UUID workspaceId, String rawUrl, String rawPrId) {
        if (!rawPrId.isEmpty()) {
            UUID id = ReadContext.parseId(rawPrId);
            return id == null ? null : findPullRequestById(workspaceId, id);
        }
        String normalized = normalizePrUrl(rawUrl);
        if (normalized == null) {
            return null;
        }
        ResolvedPr gh = jdbc.sql("""
                SELECT id, pr_number, repo_owner, repo_name, html_url
                FROM github_pull_request
                WHERE workspace_id = ? AND lower(rtrim(html_url, '/')) = ?
                LIMIT 1
                """)
                .params(workspaceId, normalized)
                .query((rs, i) -> new ResolvedPr(
                        rs.getObject("id", UUID.class),
                        "github",
                        rs.getInt("pr_number"),
                        rs.getString("repo_owner"),
                        rs.getString("repo_name"),
                        rs.getString("html_url"),
                        true))
                .optional()
                .orElse(null);
        if (gh != null) {
            return gh;
        }
        return jdbc.sql("""
                SELECT id, provider, pr_number, repo_owner, repo_name, html_url
                FROM vcs_pull_request
                WHERE workspace_id = ? AND lower(rtrim(html_url, '/')) = ?
                LIMIT 1
                """)
                .params(workspaceId, normalized)
                .query((rs, i) -> new ResolvedPr(
                        rs.getObject("id", UUID.class),
                        rs.getString("provider"),
                        rs.getInt("pr_number"),
                        rs.getString("repo_owner"),
                        rs.getString("repo_name"),
                        rs.getString("html_url"),
                        false))
                .optional()
                .orElse(null);
    }

    private ResolvedPr findPullRequestById(UUID workspaceId, UUID prId) {
        ResolvedPr gh = jdbc.sql("""
                SELECT id, pr_number, repo_owner, repo_name, html_url
                FROM github_pull_request
                WHERE id = ? AND workspace_id = ?
                """)
                .params(prId, workspaceId)
                .query((rs, i) -> new ResolvedPr(
                        rs.getObject("id", UUID.class),
                        "github",
                        rs.getInt("pr_number"),
                        rs.getString("repo_owner"),
                        rs.getString("repo_name"),
                        rs.getString("html_url"),
                        true))
                .optional()
                .orElse(null);
        if (gh != null) {
            return gh;
        }
        return jdbc.sql("""
                SELECT id, provider, pr_number, repo_owner, repo_name, html_url
                FROM vcs_pull_request
                WHERE id = ? AND workspace_id = ?
                """)
                .params(prId, workspaceId)
                .query((rs, i) -> new ResolvedPr(
                        rs.getObject("id", UUID.class),
                        rs.getString("provider"),
                        rs.getInt("pr_number"),
                        rs.getString("repo_owner"),
                        rs.getString("repo_name"),
                        rs.getString("html_url"),
                        false))
                .optional()
                .orElse(null);
    }

    private static String normalizePrUrl(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        String candidate = raw.strip();
        if (!candidate.contains("://")) {
            candidate = "https://" + candidate;
        }
        try {
            URI uri = URI.create(candidate);
            if (uri.getHost() == null || uri.getRawPath() == null) {
                return null;
            }
            String base = uri.getScheme() + "://" + uri.getHost() + uri.getRawPath();
            Matcher m = PR_URL_PATTERN.matcher(base);
            if (!m.matches()) {
                return null;
            }
            return m.group(1).replaceFirst("/+$", "").toLowerCase(Locale.ROOT);
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    private void publishPullRequestsChanged(UUID workspaceId, UUID issueId) {
        actors.publishRealtimeOnly(new WorkspaceEvent(
                "pull_request:updated",
                workspaceId,
                "system",
                null,
                Map.of("issue_id", issueId.toString(), "linked_issue_ids", List.of(issueId.toString())),
                null));
    }

    private PullRequestCardView mapGitHubPrRow(ResultSet rs, String identifier) throws SQLException {
        String headSha = Objects.toString(rs.getString("head_sha"), "");
        snapshots.enqueueView(rs);
        String snapHeadSha = Objects.toString(rs.getString("snapshot_head_sha"), "");
        Timestamp fetchedAt = rs.getTimestamp("snapshot_fetched_at");
        boolean snapshotAvailable = snapshots.configured() && fetchedAt != null && !snapHeadSha.isEmpty() && snapHeadSha.equals(headSha);
        String state = rs.getString("state");
        boolean stale = snapshotAvailable
                && ("open".equals(state) || "draft".equals(state))
                && Duration.between(fetchedAt.toInstant(), Instant.now()).compareTo(SNAPSHOT_STALE_THRESHOLD) > 0;

        long total = snapshotAvailable ? rs.getLong("checks_total") : 0L;
        long passed = snapshotAvailable ? rs.getLong("checks_passed") : 0L;
        long failed = snapshotAvailable ? rs.getLong("checks_failed") : 0L;
        long running = snapshotAvailable ? rs.getLong("checks_running") : 0L;
        String rollup = snapshotAvailable ? lowerOrNull(rs.getString("checks_rollup_state")) : null;
        String conclusion = snapshotAvailable ? rollupToConclusion(rollup, failed, running, passed) : null;
        List<String> failedNames = snapshotAvailable ? readTextArray(rs.getArray("failed_check_names")) : List.of();
        String title = rs.getString("title");
        String branch = rs.getString("branch");

        return new PullRequestCardView(
                rs.getObject("id", UUID.class).toString(),
                "github",
                rs.getObject("workspace_id", UUID.class).toString(),
                rs.getString("repo_owner"),
                rs.getString("repo_name"),
                rs.getInt("pr_number"),
                title,
                state,
                rs.getString("html_url"),
                branch,
                rs.getString("author_login"),
                rs.getString("author_avatar_url"),
                ReadContext.timestamp(rs.getTimestamp("merged_at")),
                ReadContext.timestamp(rs.getTimestamp("closed_at")),
                ReadContext.timestamp(rs.getTimestamp("pr_created_at")),
                ReadContext.timestamp(rs.getTimestamp("pr_updated_at")),
                rs.getString("mergeable_state"),
                snapshotAvailable,
                snapshotAvailable ? lowerOrNull(rs.getString("api_mergeable")) : null,
                snapshotAvailable ? lowerOrNull(rs.getString("api_merge_state_status")) : null,
                rollup,
                conclusion,
                total,
                passed,
                failed,
                running,
                running,
                failedNames,
                snapshotAvailable ? ReadContext.timestamp(fetchedAt) : null,
                stale,
                rs.getLong("additions"),
                rs.getLong("deletions"),
                rs.getLong("changed_files"),
                prLinkSource(rs.getString("linked_by_type"), identifier, title, branch));
    }

    private PullRequestCardView mapVcsPrRow(ResultSet rs, String identifier) throws SQLException {
        long total = rs.getLong("checks_total");
        long passed = rs.getLong("checks_passed");
        long failed = rs.getLong("checks_failed");
        long pending = rs.getLong("checks_pending");
        String conclusion = aggregateChecksConclusion(failed, passed, pending, total);
        String title = rs.getString("title");
        String branch = rs.getString("branch");

        return new PullRequestCardView(
                rs.getObject("id", UUID.class).toString(),
                rs.getString("provider"),
                rs.getObject("workspace_id", UUID.class).toString(),
                rs.getString("repo_owner"),
                rs.getString("repo_name"),
                rs.getInt("pr_number"),
                title,
                rs.getString("state"),
                rs.getString("html_url"),
                branch,
                rs.getString("author_login"),
                rs.getString("author_avatar_url"),
                ReadContext.timestamp(rs.getTimestamp("merged_at")),
                ReadContext.timestamp(rs.getTimestamp("closed_at")),
                ReadContext.timestamp(rs.getTimestamp("pr_created_at")),
                ReadContext.timestamp(rs.getTimestamp("pr_updated_at")),
                null,
                null,
                null,
                null,
                null,
                conclusion,
                total,
                passed,
                failed,
                pending,
                pending,
                List.of(),
                null,
                false,
                rs.getLong("additions"),
                rs.getLong("deletions"),
                rs.getLong("changed_files"),
                prLinkSource(rs.getString("linked_by_type"), identifier, title, branch));
    }

    private static String prLinkSource(String linkedByType, String identifier, String title, String branch) {
        if ("member".equals(linkedByType)) {
            return "manual";
        }
        if (containsIdentifier(title, identifier)) {
            return "title";
        }
        if (containsIdentifier(branch, identifier)) {
            return "branch";
        }
        return "auto";
    }

    private static boolean containsIdentifier(String text, String identifier) {
        if (text == null || identifier == null || identifier.isEmpty()) {
            return false;
        }
        Pattern p = Pattern.compile("(?i)(?<![A-Z0-9_])" + Pattern.quote(identifier) + "(?![A-Z0-9_])");
        return p.matcher(text).find();
    }

    private static String rollupToConclusion(String rollupLower, long failed, long running, long passed) {
        if (rollupLower == null || rollupLower.isEmpty()) {
            return null;
        }
        return switch (rollupLower) {
            case "failure", "error" -> "failed";
            case "pending", "expected" -> "pending";
            case "success" -> "passed";
            default -> aggregateChecksConclusion(failed, passed, running, failed + passed + running);
        };
    }

    private static String aggregateChecksConclusion(long failed, long passed, long pending, long total) {
        if (total <= 0) return null;
        if (failed > 0) return "failed";
        if (pending > 0) return "pending";
        if (passed > 0) return "passed";
        return null;
    }

    private static String lowerOrNull(String s) {
        return (s == null || s.isEmpty()) ? null : s.toLowerCase(Locale.ROOT);
    }

    private static List<String> readTextArray(Array arr) throws SQLException {
        if (arr == null) return List.of();
        Object raw = arr.getArray();
        if (!(raw instanceof Object[] items) || items.length == 0) return List.of();
        List<String> out = new ArrayList<>(items.length);
        for (Object item : items) {
            if (item != null) out.add(item.toString());
        }
        return out;
    }
}
