package ai.multica.server.reads;

import java.util.UUID;
import org.springframework.stereotype.Service;

/** Resolve issue identifiers with the same visibility check as issue details. */
@Service
public class AppsAccess {
    private final IssueDetails issues;

    AppsAccess(IssueDetails issues) {
        this.issues = issues;
    }

    public UUID issueId(ReadContext ctx) {
        var issue = issues.load(ctx);
        return issue == null ? null : issue.id();
    }
}
