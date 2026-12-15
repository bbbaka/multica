package ai.multica.server.daemon;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.Arrays;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoSettings;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

@MockitoSettings
class TaskSupplementGateTest {
    private final UUID task = UUID.randomUUID();
    private final UUID workspace = UUID.randomUUID();
    private final UUID owner = UUID.randomUUID();
    private final ObjectMapper json = new ObjectMapper();
    @Mock ValueOperations<String, String> values;

    private TaskSupplementGate gate() {
        var redis = mock(StringRedisTemplate.class);
        when(redis.opsForValue()).thenReturn(values);
        return new TaskSupplementGate(redis, json);
    }

    @Test
    void disconnectedOrAbsentRedisRequiresDatabaseReads() {
        var disabled = new TaskSupplementGate(null, json);
        assertThat(disabled.load(task, true).version()).isNull();
        var unavailable = gate();
        when(values.multiGet(any())).thenThrow(new RedisConnectionFailureException("offline"));
        doThrow(new RedisConnectionFailureException("offline")).when(values)
                .set(anyString(), anyString(), any(Duration.class));
        var snapshot = unavailable.load(task, true);
        assertThat(snapshot.version()).isNull();
        assertThat(snapshot.idle()).isNull();
        unavailable.markIdle(task, snapshot.version(), true, workspace, "daemon", owner);
        verifyNoMoreInteractions(values);
        unavailable.signal(task);
        unavailable.markIdle(task, "initial", true, workspace, "daemon", owner);
    }

    @Test
    void staleCorruptAndIncompatibleMarkersAreMisses() {
        var gate = gate();
        String marker = """
                {"v":"opaque","a":true,"w":"%s","d":"daemon","o":"%s"}
                """.formatted(workspace, owner);
        when(values.multiGet(any()))
                .thenReturn(Arrays.asList(null, null))
                .thenReturn(Arrays.asList("opaque", "{"))
                .thenReturn(Arrays.asList("opaque", marker.replace(owner.toString(), "invalid")))
                .thenReturn(Arrays.asList("next", marker))
                .thenReturn(Arrays.asList("opaque", marker));
        assertThat(gate.load(task, true)).isEqualTo(new TaskSupplementGate.Snapshot("", null));
        assertThat(gate.load(task, true)).isEqualTo(new TaskSupplementGate.Snapshot("opaque", null));
        assertThat(gate.load(task, true).idle()).isNull();
        assertThat(gate.load(task, true).idle()).isNull();
        assertThat(gate.load(task, false).idle()).isNull();
        assertThat(gate.load(task, true).idle()).isEqualTo(new TaskSupplementGate.Idle(workspace, "daemon", owner));
    }
}
