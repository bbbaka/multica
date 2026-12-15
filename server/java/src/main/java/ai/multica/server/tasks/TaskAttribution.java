package ai.multica.server.tasks;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;

/** Resolved human attribution snapshot stamped onto an {@code agent_task_queue} row (MUL-4302). */
public record TaskAttribution(
        UUID originatorUserId,
        UUID accountableUserId,
        String source,
        String evidenceKind,
        UUID evidenceRefId,
        UUID delegatedFromTaskId,
        UUID ruleVersionId,
        boolean humanAction,
        Instant humanActedAt) {

    // Inheriting a principal for access control does not imply a new member action.
    public TaskAttribution(UUID originatorUserId, UUID accountableUserId, String source,
                           String evidenceKind, UUID evidenceRefId, UUID delegatedFromTaskId, UUID ruleVersionId) {
        this(originatorUserId, accountableUserId, source, evidenceKind, evidenceRefId, delegatedFromTaskId,
                ruleVersionId, false, null);
    }

    public static final String SOURCE_DIRECT_HUMAN = "direct_human";
    public static final String SOURCE_DELEGATION = "delegation";
    public static final String SOURCE_COMMENT_SOURCE = "comment_source";
    public static final String SOURCE_TRIGGER_OWNER = "trigger_owner";
    public static final String SOURCE_RULE_OWNER = "rule_owner";
    public static final String SOURCE_OWNER_FALLBACK = "owner_fallback";
    public static final String SOURCE_UNATTRIBUTED = "unattributed";

    public static final String EVIDENCE_ISSUE_ASSIGNMENT = "issue_assignment";
    public static final String EVIDENCE_COMMENT = "comment";
    public static final String EVIDENCE_DOC_COMMENT = "doc_comment";
    public static final String EVIDENCE_CHAT_SESSION = "chat_session";
    public static final String EVIDENCE_QUICK_CREATE = "quick_create";
    public static final String EVIDENCE_AUTOPILOT_RUN = "autopilot_run";
    public static final String EVIDENCE_DELEGATED_FAILURE = "delegated_failure";
    public static final String EVIDENCE_AGENT_OWNER = "agent_owner";

    private static final Set<String> PRECISE_SOURCES = Set.of(
            SOURCE_DIRECT_HUMAN,
            SOURCE_DELEGATION,
            SOURCE_COMMENT_SOURCE,
            SOURCE_TRIGGER_OWNER,
            SOURCE_RULE_OWNER);

    public boolean isPrecise() {
        return source != null && PRECISE_SOURCES.contains(source);
    }

    public boolean isUnattributed() {
        return source == null || source.isEmpty() || SOURCE_UNATTRIBUTED.equals(source);
    }

    /** Human principal bounding run access: originator if present, otherwise accountable user. */
    public UUID effectiveHumanPrincipal() {
        return originatorUserId != null ? originatorUserId : accountableUserId;
    }

    public static TaskAttribution directHuman(UUID userId, String evidenceKind, UUID evidenceRefId) {
        return directHuman(userId, evidenceKind, evidenceRefId, null);
    }

    static TaskAttribution directHuman(UUID userId, String evidenceKind, UUID evidenceRefId, Instant actedAt) {
        if (userId == null) {
            return unattributed();
        }
        return new TaskAttribution(userId, userId, SOURCE_DIRECT_HUMAN, evidenceKind, evidenceRefId, null, null, true, actedAt);
    }

    public static TaskAttribution unattributed() {
        return new TaskAttribution(null, null, SOURCE_UNATTRIBUTED, null, null, null, null);
    }

    public static TaskAttribution ownerFallback(UUID agentOwnerId, UUID agentId) {
        if (agentOwnerId == null) {
            return unattributed();
        }
        return new TaskAttribution(
                null,
                agentOwnerId,
                SOURCE_OWNER_FALLBACK,
                EVIDENCE_AGENT_OWNER,
                agentId,
                null,
                null);
    }
}
