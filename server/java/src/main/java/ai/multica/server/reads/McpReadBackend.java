package ai.multica.server.reads;

import jakarta.servlet.http.HttpServletRequest;
import java.util.Objects;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Component;
import org.springframework.util.LinkedMultiValueMap;

/** The read and document operations exposed by the public MCP in-process router. */
@Component
public record McpReadBackend(
        WorkspaceController workspaces, IssueListController issues, IssueSearchController issueSearch,
        IssueDetailsController issue, IssueCommentController comments, DocumentController docs,
        DocumentSearch docSearch, DocumentMutationContent docContent, DocumentMutationLocal docMutation,
        ProjectController projects, ProjectSearch projectSearch, ProjectResourceController resources,
        AgentCatalogController agents, SquadController squads) {

    public enum Operation {
        WORKSPACES, ISSUES, ISSUE_SEARCH, ISSUE, COMMENTS, PINNED, DOCS, DOC_SEARCH, DOC,
        CREATE_DOC, UPDATE_DOC, EDIT_DOC, PROJECTS, PROJECT_SEARCH, PROJECT, RESOURCES, AGENTS, SQUADS
    }

    public ResponseEntity<?> invoke(Operation operation, HttpServletRequest request, String id) {
        return switch (operation) {
            case WORKSPACES -> workspaces.workspaces(request);
            case ISSUES -> issues.list(request);
            case ISSUE_SEARCH -> issueSearch.search(request);
            case ISSUE -> issue.detail(request, id);
            case COMMENTS -> comments.list(request, id);
            case PINNED -> comments.pinned(request, id);
            case DOCS -> docs.docs(request, Objects.toString(request.getParameter("scope"), ""));
            case DOC_SEARCH -> docSearch.search(request);
            case DOC -> docs.doc(request, id);
            case CREATE_DOC -> docContent.create(request);
            case UPDATE_DOC -> docMutation.update(request, id);
            case EDIT_DOC -> docMutation.edit(request, id);
            case PROJECTS -> {
                var params = new LinkedMultiValueMap<String, String>();
                request.getParameterMap().forEach((key, values) -> params.addAll(key, java.util.List.of(values)));
                yield projects.projects(request, params);
            }
            case PROJECT_SEARCH -> projectSearch.search(request);
            case PROJECT -> projects.project(request, id);
            case RESOURCES -> resources.collection(request, id);
            case AGENTS -> agents.list(request);
            case SQUADS -> squads.list(request);
        };
    }
}
