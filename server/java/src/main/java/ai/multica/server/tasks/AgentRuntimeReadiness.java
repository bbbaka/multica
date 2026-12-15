package ai.multica.server.tasks;

import java.sql.Types;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

/** Distinguishes a disconnected daemon from a runtime that cannot accept work. */
@Service
public final class AgentRuntimeReadiness {
    public enum Availability { READY, WAITABLE, BLOCKED }

    public record Repair(String command, String shell) {}

    public record Verdict(Availability availability, String reasonCode, String detail, Repair repair) {
        private Verdict(Availability availability, String reason, String detail) {
            this(availability, reason, detail, null);
        }

        public boolean blocked() {
            return availability == Availability.BLOCKED;
        }
    }

    private final JdbcClient jdbc;

    public AgentRuntimeReadiness(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public Verdict evaluate(UUID workspaceId, UUID agentOwnerId, UUID runtimeId) {
        if (runtimeId == null) {
            return missingRuntime();
        }
        return jdbc.sql("""
                SELECT status, visibility = 'private' AND owner_id IS NOT NULL
                           AND NOT COALESCE(owner_id = :owner OR :owner = ANY(shared_with), false) AS inaccessible,
                       metadata #>> '{offline_reason,code}' AS code,
                       metadata #>> '{offline_reason,detail}' AS detail,
                       metadata #>> '{offline_reason,repair,command}' AS repair_command,
                       metadata #>> '{offline_reason,repair,shell}' AS repair_shell,
                       metadata #> '{offline_reason,installing}' = 'true'::jsonb
                           AND updated_at > now() - interval '5 minutes' AS installing
                FROM agent_runtime WHERE id = :runtime AND workspace_id = :workspace
                """)
                .param("owner", agentOwnerId, Types.OTHER)
                .param("runtime", runtimeId)
                .param("workspace", workspaceId)
                .query((rs, i) -> {
                    if (rs.getBoolean("inaccessible")) {
                        return new Verdict(Availability.BLOCKED, "runtime_access_denied",
                                "agent owner does not have access to the private runtime");
                    }
                    String status = rs.getString("status");
                    if ("online".equals(status)) {
                        return new Verdict(Availability.READY, "", "");
                    }
                    String code = rs.getString("code");
                    String detail = rs.getString("detail");
                    if ("not_executable".equals(code)) {
                        String command = rs.getString("repair_command");
                        var repair = command == null || command.isEmpty() ? null
                                : new Repair(command, rs.getString("repair_shell"));
                        return new Verdict(Availability.BLOCKED, "runtime_unusable", detail == null ? "" : detail, repair);
                    }
                    if ("dsh_profile".equals(code) && !rs.getBoolean("installing")) {
                        return new Verdict(Availability.BLOCKED, "runtime_profile_missing", detail == null ? "" : detail);
                    }
                    return new Verdict(Availability.WAITABLE, "runtime_offline", "agent runtime is " + status);
                })
                .optional().orElseGet(AgentRuntimeReadiness::missingRuntime);
    }

    private static Verdict missingRuntime() {
        return new Verdict(Availability.BLOCKED, "agent_runtime_required", "agent has no runtime bound");
    }
}
