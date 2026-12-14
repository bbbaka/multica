package ai.multica.server.reads;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import ai.multica.server.auth.SessionTokens;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.MockMvcPrint;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.transaction.annotation.Transactional;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "REDIS_URL=",
        "JWT_SECRET=task-access-test-key", "ACCESS_ALLOWED_EMAILS=", "MULTICA_CLOUD_URL=https://example.invalid"})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
@AutoConfigureMockMvc(print = MockMvcPrint.NONE)
@Transactional
class ProjectMutationCloudTest {
    @Autowired JdbcTemplate jdbc;
    @Autowired MockMvc mvc;
    @Autowired SessionTokens sessions;

    @Test
    void gatedGrowthFailsClosedWhileExistingAccessAndReductionsRemainAvailable() throws Exception {
        UUID workspace = UUID.randomUUID();
        UUID owner = UUID.randomUUID();
        UUID guest = UUID.randomUUID();
        jdbc.update("INSERT INTO workspace (id, name, slug) VALUES (?, 'Projects', ?)", workspace, "cloud-" + workspace);
        jdbc.update("INSERT INTO \"user\" (id, name, email) VALUES (?, 'Owner', ?), (?, 'Guest', ?)",
                owner, owner + "@example.test", guest, guest + "@example.test");
        jdbc.update("INSERT INTO member (workspace_id, user_id, role) VALUES (?, ?, 'owner'), (?, ?, 'guest')",
                workspace, owner, workspace, guest);
        UUID open = jdbc.queryForObject("INSERT INTO project (workspace_id, title) VALUES (?, 'Open') RETURNING id",
                UUID.class, workspace);
        UUID restricted = jdbc.queryForObject("""
                INSERT INTO project (workspace_id, title, visibility) VALUES (?, 'Hidden', 'private') RETURNING id
                """, UUID.class, workspace);
        String token = "Bearer " + sessions.issue(owner, owner + "@example.test", "Owner");
        String base = "/api/projects/";
        for (var request : java.util.List.of(
                post(base).content("{\"title\":\"New\",\"visibility\":\"private\"}"),
                put(base + open).content("{\"visibility\":\"private\"}"),
                post(base + open + "/members").content("{\"user_ids\":[\"" + guest + "\"]}"))) {
            mvc.perform(request.header("Authorization", token).header("X-Workspace-ID", workspace)
                    .contentType("application/json")).andExpect(status().isServiceUnavailable());
        }
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM project WHERE workspace_id = ?", Long.class, workspace))
                .isEqualTo(2);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM project_member WHERE workspace_id = ?", Long.class, workspace))
                .isZero();
        mvc.perform(post(base + restricted + "/join").header("Authorization", token).header("X-Workspace-ID", workspace))
                .andExpect(status().isOk());
        mvc.perform(post(base + restricted + "/members").content("{\"user_ids\":[\"" + owner + "\"]}")
                .header("Authorization", token).header("X-Workspace-ID", workspace).contentType("application/json"))
                .andExpect(status().isOk());
        mvc.perform(put(base + restricted).content("{\"visibility\":\"workspace\"}")
                .header("Authorization", token).header("X-Workspace-ID", workspace).contentType("application/json"))
                .andExpect(status().isOk());
    }
}
