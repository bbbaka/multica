package ai.multica.server.reads;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import org.junit.jupiter.api.Test;

class DocumentMutationTicketTest {
    @Test
    void ticketMatchesTheCollaborationServiceVector() {
        // Same inputs as server/internal/collab.TestSignTicketMatchesCollabService.
        String token = DocumentMutationTicket.sign("s3cret", "doc:0193a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b", "ws-1",
                "member", "11111111-1111-1111-1111-111111111111", "Ada", Instant.ofEpochMilli(4102444500123L));
        assertThat(token).isEqualTo("eyJkIjoiZG9jOjAxOTNhMWIyLWMzZDQtN2U1Zi04YTliLTBjMWQyZTNmNGE1YiIsInciOiJ3cy0xIiwidCI6Im1lbWJlciIs"
                + "ImkiOiIxMTExMTExMS0xMTExLTExMTEtMTExMS0xMTExMTExMTExMTEiLCJuIjoiQWRhIiwicm8iOmZhbHNlLCJleHAiOjQxMDI0NDQ4MDAsImlhdCI6NDEwMjQ0NDUwMDEyM30"
                + ".sHwYT0Gn_m1spKKqMtcFqM2bexo9KbGuEZ9TA6e5u6U");
    }
}
