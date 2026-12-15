package ai.multica.server.daemon;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.multica.server.daemon.DaemonModels.DaemonApiException;
import ai.multica.server.daemon.DaemonModels.PendingIdHint;
import ai.multica.server.daemon.RuntimeRedisStores.LocalSkillListView;
import ai.multica.server.daemon.RuntimeRedisStores.ModelCatalogSnapshot;
import ai.multica.server.daemon.RuntimeRedisStores.ModelListView;
import ai.multica.server.daemon.RuntimeRedisStores.UpdateView;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;

class DaemonUnitAndStoreTest {
    private final ObjectMapper json = new ObjectMapper();

    @Test
    void runtimeCatalogHelpersFollowGoProtocolAndSanitizationRules() {
        assertThat(DaemonRuntimeCatalog.isSupportedRegisterProvider("claude")).isTrue();
        assertThat(DaemonRuntimeCatalog.isSupportedRegisterProvider("codex")).isTrue();
        assertThat(DaemonRuntimeCatalog.isSupportedRegisterProvider("qoder_cloud")).isTrue();
        assertThat(DaemonRuntimeCatalog.isSupportedRegisterProvider("unknown_cli")).isFalse();

        assertThat(DaemonRuntimeCatalog.runtimeProtocolFamily("claude")).isEqualTo("claude");
        assertThat(DaemonRuntimeCatalog.runtimeProtocolFamily("openclaw")).isEqualTo("openclaw");
        assertThat(DaemonRuntimeCatalog.runtimeProtocolFamily("unknown")).isNull();

        String taskToken = DaemonRuntimeCatalog.generateTaskToken();
        String daemonToken = DaemonRuntimeCatalog.generateDaemonToken();
        assertThat(taskToken).startsWith("mat_").hasSize(44);
        assertThat(daemonToken).startsWith("mdt_").hasSize(44);
        assertThat(DaemonRuntimeCatalog.sha256Hex("abc"))
                .isEqualTo("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");

        UUID taskId = UUID.randomUUID();
        UUID msgId1 = DaemonRuntimeCatalog.deterministicMessageId(taskId, "seq:7");
        UUID msgId2 = DaemonRuntimeCatalog.deterministicMessageId(taskId, "seq:7");
        UUID msgId3 = DaemonRuntimeCatalog.deterministicMessageId(taskId, "seq:8");
        assertThat(msgId1).isEqualTo(msgId2).isNotEqualTo(msgId3);
        assertThat(msgId1.version()).isEqualTo(5);
        assertThat(DaemonRuntimeCatalog.deterministicMessageId(UUID.fromString("00000000-0000-0000-0000-000000000000"), "seq:7"))
                .isEqualTo(UUID.fromString("ec14040f-b399-5fbe-a460-f20a5f7fbf08"));

        assertThat(DaemonRuntimeCatalog.sanitizePgText("hello\0world")).isEqualTo("helloworld");
        assertThat(DaemonRuntimeCatalog.sanitizeWaitReason("local_directory /Users/alice/projects/foo (held by task a1b2c3d4)"))
                .isEmpty();
        assertThat(DaemonRuntimeCatalog.sanitizeWaitReason("foo (held by task a1b2c3d4)"))
                .isEqualTo("foo (held by task a1b2c3d4)");
        assertThat(DaemonRuntimeCatalog.sanitizeWaitReason("local_directory"))
                .isEqualTo("local_directory");

        assertThat(DaemonRuntimeCatalog.classifyFailureReason(null, "ECONNRESET while connecting"))
                .isNotEmpty();
        assertThat(DaemonRuntimeCatalog.isAutoRetryable("network", 1, 3)).isTrue();
    }

    @Test
    void vcsSecretBoxEncryptsAndDecryptsAes256GcmPayloads() {
        byte[] rawKey = new byte[32];
        for (int i = 0; i < rawKey.length; i++) {
            rawKey[i] = (byte) (i + 1);
        }
        String b64Key = Base64.getEncoder().encodeToString(rawKey);
        MockEnvironment env = new MockEnvironment()
                .withProperty("MULTICA_VCS_SECRET_KEY", b64Key)
                .withProperty("MULTICA_PLUGIN_SECRET_KEY", b64Key);
        VcsSecretBox box = new VcsSecretBox(env);
        assertThat(box.isVcsConfigured()).isTrue();
        assertThat(box.isPluginConfigured()).isTrue();

        String sealed = box.sealVcsBase64("{\"qoder_token\":\"secret_123\"}");
        assertThat(sealed).isNotBlank().doesNotContain("secret_123");
        assertThat(box.openVcsBase64(sealed)).isEqualTo("{\"qoder_token\":\"secret_123\"}");

        byte[] tampered = Base64.getDecoder().decode(sealed);
        tampered[tampered.length - 1] ^= 0x01;
        String tamperedB64 = Base64.getEncoder().encodeToString(tampered);
        assertThatThrownBy(() -> box.openVcsBase64(tamperedB64)).isInstanceOf(RuntimeException.class);
    }

    @Test
    void inMemoryStoresSupportSkillsModelsAndMachineKeyedUpdates() {
        RuntimeRedisStores stores = RuntimeRedisStores.inMemory(json);
        assertThat(stores.isUsingRedis()).isFalse();

        UUID runtimeId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();

        // Liveness
        assertThat(stores.isAlive(runtimeId)).isFalse();
        stores.recordHeartbeat(runtimeId);
        assertThat(stores.isAlive(runtimeId)).isTrue();
        stores.forgetLiveness(runtimeId);
        assertThat(stores.isAlive(runtimeId)).isFalse();

        // Local skills list flow
        LocalSkillListView listReq = stores.createLocalSkillListRequest(runtimeId);
        assertThat(listReq.status()).isEqualTo("pending");
        PendingIdHint poppedList = stores.popPendingLocalSkillList(runtimeId);
        assertThat(poppedList).isNotNull();
        assertThat(poppedList.id()).isEqualTo(listReq.id());
        assertThat(stores.getLocalSkillListRequest(runtimeId, listReq.id()).status()).isEqualTo("running");
        assertThat(stores.reportLocalSkillListResult(
                        runtimeId,
                        listReq.id(),
                        "completed",
                        json.valueToTree(List.of(Map.of("key", "git-commit", "name", "Git Commit"))),
                        true,
                        json.createArrayNode(),
                        false,
                        null))
                .isTrue();
        LocalSkillListView completedList = stores.getLocalSkillListRequest(runtimeId, listReq.id());
        assertThat(completedList.status()).isEqualTo("completed");
        assertThat(completedList.skills().size()).isEqualTo(1);

        // Model list + catalog cache
        ModelListView modelReq = stores.createModelListRequest(runtimeId);
        PendingIdHint poppedModels = stores.popPendingModelList(runtimeId);
        assertThat(poppedModels).isNotNull();
        assertThat(poppedModels.id()).isEqualTo(modelReq.id());
        assertThat(stores.reportModelListResult(
                        runtimeId,
                        modelReq.id(),
                        "completed",
                        json.valueToTree(List.of(Map.of("id", "claude-sonnet-4-5", "name", "Claude Sonnet 4.5"))),
                        null,
                        true,
                        null,
                        false,
                        false))
                .isTrue();
        ModelListView completedModels = stores.getModelListRequest(runtimeId, modelReq.id());
        assertThat(completedModels.status()).isEqualTo("completed");
        ModelCatalogSnapshot cached = stores.getCachedModelCatalog(runtimeId);
        assertThat(cached).isNotNull();
        assertThat(cached.supported()).isTrue();
        assertThat(cached.models().size()).isEqualTo(1);

        // Update reservation conflict & cancel
        String machineKey = "daemon:host-a";
        UpdateView upd = stores.createUpdate(runtimeId, machineKey, "0.7.0", userId, true);
        assertThat(upd.status()).isEqualTo("pending");
        assertThat(upd.cancellable()).isTrue();

        assertThatThrownBy(() -> stores.createUpdate(runtimeId, machineKey, "0.7.1", userId, false))
                .isInstanceOf(DaemonApiException.class)
                .satisfies(ex -> assertThat(((DaemonApiException) ex).status()).isEqualTo(409));

        UpdateView cancelled = stores.cancelUpdate(runtimeId, machineKey, upd.id());
        assertThat(cancelled.status()).isEqualTo("cancelled");
        assertThat(cancelled.cancellable()).isFalse();
        assertThat(stores.getActiveUpdate(machineKey)).isNull();
    }
}
