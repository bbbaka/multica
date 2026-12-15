package ai.multica.server.tasks;

/**
 * Classifies how an issue task run was initiated for triage and blocker admission checks:
 * DERIVED runs (assignment, status transition, workflow handoff) are blocked by triage and open
 * blockers, whereas NAMED runs (explicit @mention, manual rerun, explicit call) bypass triage.
 */
public enum RunOrigin {
    DERIVED,
    NAMED
}
