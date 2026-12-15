package ai.multica.server.reads;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

abstract class IssueTableFixture extends IssueListFixture {
    JsonNode table(String endpoint, Object request, int status) throws Exception {
        return response(post("/api/issues/table/" + endpoint).contentType("application/json")
                .content(json.writeValueAsBytes(request)), status);
    }

    ObjectNode rowsRequest() {
        var request = json.createObjectNode();
        request.putObject("query").putObject("scope").put("kind", "workspace");
        request.putObject("group").put("kind", "none");
        return request;
    }
}
