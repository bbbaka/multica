package ai.multica.server.channels;

import static org.assertj.core.api.Assertions.assertThat;

import ai.multica.server.IsolatedTestSchema;
import java.util.Base64;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.jdbc.JdbcConnectionDetails;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.mock.env.MockEnvironment;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "JWT_SECRET=weixin-cleanup-test"})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
class WeixinStateDatabaseTest {
    @Autowired JdbcConnectionDetails database;

    @Test
    void onlyConfiguredProviderRemovesOldLoginsAndOrphanedAccountState() throws Exception {
        try (var schema = new IsolatedTestSchema(database, "channel_installation", "weixin_account_state", "weixin_login_session")) {
            var db = schema.db;
            var installation = UUID.randomUUID();
            db.update("""
                    INSERT INTO channel_installation(id,workspace_id,agent_id,installer_user_id,channel_type,status)
                    VALUES (?,gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),'weixin','active')
                    """, installation);
            db.update("""
                    INSERT INTO weixin_account_state(installation_id,bot_id,user_id)
                    VALUES (?,'linked','user-1'),(gen_random_uuid(),'orphan','user-2')
                    """, installation);
            db.update("""
                    INSERT INTO weixin_login_session(id,workspace_id,agent_id,initiator_user_id,state_encrypted,expires_at)
                    SELECT gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),'state',now()+n*interval '1 minute'
                    FROM unnest(ARRAY[-65,-55,5]) AS n
                    """);
            var weixin = new WeixinProvider(schema.client, null, null);
            var env = new MockEnvironment();
            weixin.weixinStateCleanup(env).action().run();
            assertThat(db.queryForObject("SELECT count(*) FROM weixin_login_session", Integer.class)).isEqualTo(3);
            assertThat(db.queryForObject("SELECT count(*) FROM weixin_account_state", Integer.class)).isEqualTo(2);
            env.setProperty("MULTICA_WEIXIN_SECRET_KEY", Base64.getEncoder().encodeToString(new byte[32]));
            weixin.weixinStateCleanup(env).action().run();
            assertThat(db.queryForObject("SELECT count(*) FROM weixin_login_session", Integer.class)).isEqualTo(2);
            assertThat(db.queryForObject("SELECT min(expires_at)>now()-interval '1 hour' FROM weixin_login_session", Boolean.class)).isTrue();
            assertThat(db.queryForList("SELECT installation_id FROM weixin_account_state", UUID.class)).containsExactly(installation);
        }
    }
}
