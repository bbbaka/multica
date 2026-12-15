package ai.multica.server.reads;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Timestamp;
import java.time.Instant;
import org.junit.jupiter.api.Test;

class SquadStatusTest {
    @Test
    void heartbeatWindowIsStrictAndDoesNotOverrideActiveOrArchivedAgents() {
        Instant now = Instant.parse("2026-05-18T12:00:00Z");
        var recent = Timestamp.from(now.minusSeconds(299));
        var stale = Timestamp.from(now.minusSeconds(300));
        assertThat(SquadStatus.presence(true, true, "online", recent, now)).isEqualTo("archived");
        assertThat(SquadStatus.presence(true, false, "offline", stale, now)).isEqualTo("archived");
        assertThat(SquadStatus.presence(false, true, "offline", stale, now)).isEqualTo("working");
        assertThat(SquadStatus.presence(false, true, null, null, now)).isEqualTo("working");
        assertThat(SquadStatus.presence(false, false, "online", stale, now)).isEqualTo("idle");
        assertThat(SquadStatus.presence(false, false, "offline", recent, now)).isEqualTo("unstable");
        assertThat(SquadStatus.presence(false, false, "offline", stale, now)).isEqualTo("offline");
        assertThat(SquadStatus.presence(false, false, "offline", null, now)).isEqualTo("offline");
        assertThat(SquadStatus.presence(false, false, null, recent, now)).isEqualTo("offline");
    }
}
