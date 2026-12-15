package ai.multica.server.plugins;

import ai.multica.server.RequestJson;
import ai.multica.server.auth.Authentication;
import ai.multica.server.auth.NoSessionRequired;
import ai.multica.server.auth.TaskPermission;
import ai.multica.server.plugins.PluginActionService.AuthorizedCaller;
import ai.multica.server.plugins.PluginActionService.CreateCommentInput;
import ai.multica.server.plugins.PluginActionService.InvokeHookInput;
import ai.multica.server.plugins.PluginActionService.PatchIssueInput;
import ai.multica.server.plugins.PluginActionService.PublicIssueWithEtag;
import ai.multica.server.plugins.PluginActionService.PutStorageInput;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.util.UUID;
import org.springframework.core.env.Environment;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@NoSessionRequired
@RequestMapping("/v1")
class PluginPublicController extends PluginActionEndpoints {
    PluginPublicController(PluginActionService actions, Environment env) {
        super(actions, env);
    }

    @Override
    AuthorizedCaller authorize(HttpServletRequest request, String scope) {
        return actions.authorizeTokenCaller(request, scope);
    }

    @Override
    boolean requiresBearer() {
        return true;
    }
}

@RestController
@RequestMapping("/api/plugin-bridge/v1")
class PluginBridgeController extends PluginActionEndpoints {
    private final PluginManagementService plugins;

    PluginBridgeController(PluginActionService actions, PluginManagementService plugins, Environment env) {
        super(actions, env);
        this.plugins = plugins;
    }

    @Override
    AuthorizedCaller authorize(HttpServletRequest request, String scope) {
        return actions.authorizeBridgeCaller(request, scope);
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/hooks/{key}")
    ResponseEntity<?> invokeHook(HttpServletRequest request, @PathVariable String key) {
        return call(request, "", "the hook call failed", caller -> {
            PluginActionService.requireMemberActor(caller.actor());
            InvokeHookInput body;
            try {
                body = RequestJson.read(request, InvokeHookInput.class);
            } catch (IOException e) {
                return ProblemResponses.appError(400, "invalid request body");
            }
            if (body == null || (!PluginContract.TRIGGER_UI.equals(body.trigger())
                    && !PluginContract.TRIGGER_MANUAL.equals(body.trigger()))) {
                return ProblemResponses.appError(400, "trigger must be ui or manual");
            }
            PluginContract.Hook hook;
            try {
                hook = plugins.findHook(caller.installation(), key);
            } catch (RuntimeException e) {
                return ProblemResponses.fromPluginAppException(e, "failed to load the hook");
            }
            UUID issueId = body.issueId() == null || body.issueId().isEmpty()
                    ? null : actions.resolveIssueForCaller(caller, body.issueId()).id();
            try {
                return ResponseEntity.ok(actions.invokeHook(caller, hook, body.trigger(), issueId, body.input()));
            } catch (RuntimeException e) {
                return ProblemResponses.fromPluginAppException(e, "the hook call failed");
            }
        });
    }
}

/** Both transports use the same actions. Only the bridge is allowed to act on a browser session. */
abstract class PluginActionEndpoints {
    final PluginActionService actions;
    private final Environment env;

    PluginActionEndpoints(PluginActionService actions, Environment env) {
        this.actions = actions;
        this.env = env;
    }

    abstract AuthorizedCaller authorize(HttpServletRequest request, String scope);

    boolean requiresBearer() {
        return false;
    }

    interface Action {
        ResponseEntity<?> run(AuthorizedCaller caller) throws IOException;
    }

    final ResponseEntity<?> call(HttpServletRequest request, String scope, String fallback, Action action) {
        if (requiresBearer() && request.getAttribute(Authentication.PLUGIN_BEARER_TOKEN) == null) {
            return ProblemResponses.problem(request, 401, "plugin_bearer_required", "plugin bearer token required");
        }
        if (!ProblemResponses.pluginsV1Enabled(env)) {
            return ProblemResponses.problemFeatureDisabled(request);
        }
        AuthorizedCaller caller;
        try {
            caller = authorize(request, scope);
        } catch (RuntimeException e) {
            return ProblemResponses.fromPluginActionException(request, e, "failed to authorize the Plugin call");
        }
        try {
            return action.run(caller);
        } catch (IOException e) {
            return ProblemResponses.problem(request, 400, "invalid_request", "invalid request body");
        } catch (RuntimeException e) {
            return ProblemResponses.fromPluginActionException(request, e, fallback);
        }
    }

    @TaskPermission
    @GetMapping("/context")
    ResponseEntity<?> context(HttpServletRequest request) {
        return call(request, "", "failed to load the workspace",
                caller -> ResponseEntity.ok(actions.getContext(caller, request.getParameter("issue_id"))));
    }

    private static ResponseEntity<?> issueResponse(PublicIssueWithEtag result) {
        return ResponseEntity.ok().header("ETag", result.etag()).body(result.issue());
    }

    @TaskPermission
    @GetMapping("/issues/{issue_ref}")
    ResponseEntity<?> getIssue(HttpServletRequest request, @PathVariable("issue_ref") String ref) {
        return call(request, PluginContract.SCOPE_ISSUES_READ, "failed to load the issue",
                caller -> issueResponse(actions.getIssue(caller, ref)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PatchMapping("/issues/{issue_ref}")
    ResponseEntity<?> patchIssue(HttpServletRequest request, @PathVariable("issue_ref") String ref) {
        return call(request, PluginContract.SCOPE_ISSUES_WRITE, "failed to update the issue", caller -> {
            var issue = actions.resolveIssueForCaller(caller, ref);
            return issueResponse(actions.patchIssue(caller, issue, request.getHeader("If-Match"),
                    RequestJson.read(request, PatchIssueInput.class)));
        });
    }

    @TaskPermission
    @GetMapping("/issues/{issue_ref}/comments")
    ResponseEntity<?> comments(HttpServletRequest request, @PathVariable("issue_ref") String ref) {
        return call(request, PluginContract.SCOPE_COMMENTS_READ, "failed to list comments",
                caller -> ResponseEntity.ok(actions.listComments(caller, ref)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PostMapping("/issues/{issue_ref}/comments")
    ResponseEntity<?> createComment(HttpServletRequest request, @PathVariable("issue_ref") String ref) {
        return call(request, PluginContract.SCOPE_COMMENTS_WRITE, "failed to create the comment", caller -> {
            var issue = actions.resolveIssueForCaller(caller, ref);
            byte[] bytes = request.getInputStream().readNBytes(PluginActionService.COMMENT_BODY_MAX_BYTES + 1);
            if (bytes.length > PluginActionService.COMMENT_BODY_MAX_BYTES) {
                return ProblemResponses.problem(request, 413, "invalid_request",
                        "request body too large; put long content in an attachment");
            }
            CreateCommentInput body = RequestJson.reader(CreateCommentInput.class).readValue(bytes);
            return ResponseEntity.status(201).body(actions.createComment(caller, issue, body));
        });
    }

    @TaskPermission
    @GetMapping("/tasks/{task_id}/messages")
    ResponseEntity<?> taskMessages(HttpServletRequest request, @PathVariable("task_id") String taskId) {
        return call(request, PluginContract.SCOPE_TASKS_READ, "failed to list task messages",
                caller -> ResponseEntity.ok(actions.listTaskMessages(caller, taskId,
                        request.getParameter("since"), request.getParameter("include"))));
    }

    @TaskPermission
    @GetMapping("/storage/{scope}")
    ResponseEntity<?> storage(HttpServletRequest request, @PathVariable String scope) {
        return call(request, "", "failed to list storage", caller -> ResponseEntity.ok(actions.listStorageKeys(caller, scope)));
    }

    @TaskPermission
    @GetMapping("/storage/{scope}/{key}")
    ResponseEntity<?> getStorage(HttpServletRequest request, @PathVariable String scope, @PathVariable String key) {
        return call(request, "", "failed to read storage",
                caller -> ResponseEntity.ok(actions.getStorageValue(caller, scope, key)));
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @PutMapping("/storage/{scope}/{key}")
    ResponseEntity<?> putStorage(HttpServletRequest request, @PathVariable String scope, @PathVariable String key) {
        return call(request, "", "failed to write storage", caller -> {
            var target = actions.resolveStorageTarget(caller, scope);
            var body = RequestJson.read(request, PutStorageInput.class);
            actions.putStorageValue(caller, target, key, body == null ? null : body.value());
            return ResponseEntity.noContent().build();
        });
    }

    @TaskPermission(TaskPermission.Mode.WORKSPACE)
    @DeleteMapping("/storage/{scope}/{key}")
    ResponseEntity<?> deleteStorage(HttpServletRequest request, @PathVariable String scope, @PathVariable String key) {
        return call(request, "", "failed to delete storage", caller -> {
            actions.deleteStorageValue(caller, scope, key);
            return ResponseEntity.noContent().build();
        });
    }
}
