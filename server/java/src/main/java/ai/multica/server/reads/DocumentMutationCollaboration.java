package ai.multica.server.reads;

import static ai.multica.server.reads.DocumentMutationContent.MAX_CHARS;
import static ai.multica.server.reads.DocumentMutationContent.size;
import static ai.multica.server.reads.DocumentMutationLocal.conflict;

import ai.multica.server.RequestJson;
import ai.multica.server.auth.TaskActor;
import ai.multica.server.reads.DocReads.Doc;
import ai.multica.server.reads.DocumentMutationAccess.Author;
import ai.multica.server.reads.DocumentMutationAccess.Failure;
import ai.multica.server.reads.DocumentMutationContent.Snapshot;
import ai.multica.server.reads.DocumentMutationLocal.Edit;
import ai.multica.server.reads.DocumentMutationLocal.Written;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;

/** Only collaboration callbacks persist a successful live write. Local fallback takes a fresh row lock. */
@Service
class DocumentMutationCollaboration {
    private static final String BASE = DocumentMutationAccess.SQL.statement("GetDocRevisionContent");
    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private final JdbcClient jdbc;
    private final DocReads docs;
    private final String endpoint;
    private final String secret;
    private final HttpClient client;

    DocumentMutationCollaboration(Environment env, JdbcClient jdbc, DocReads docs) {
        this.jdbc = jdbc;
        this.docs = docs;
        secret = env.getProperty("COLLAB_SECRET", "").strip();
        String raw = env.getProperty("COLLAB_INTERNAL_URL", "").strip();
        if (raw.isEmpty() || secret.isEmpty()) {
            endpoint = "";
            client = null;
            return;
        }
        URI uri;
        try {
            uri = URI.create(raw);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("invalid COLLAB_INTERNAL_URL");
        }
        if (uri.getHost() == null || !Set.of("http", "https").contains(uri.getScheme()) || uri.getUserInfo() != null
                || uri.getRawQuery() != null || uri.getRawFragment() != null) {
            throw new IllegalArgumentException("invalid COLLAB_INTERNAL_URL");
        }
        endpoint = raw.replaceFirst("/+$", "") + "/internal/documents/doc:";
        client = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).connectTimeout(TIMEOUT).build();
    }

    private record Conflict(String current, String incoming) {}
    private record EditFailure(String reason, int index, int matches) {}
    private record Result(String status, long revision, String content, boolean merged, List<Conflict> conflicts,
                          EditFailure failure) {}

    boolean enabled() {
        return client != null;
    }

    boolean flush(HttpServletRequest request, Doc doc) {
        if (!enabled() || size(doc.content()) > MAX_CHARS
                || (TaskActor.from(request) == null && !"true".equals(request.getParameter("flush")))) {
            return false;
        }
        try {
            send(doc.id(), "flush", JsonNodeFactory.instance.objectNode(), Duration.ofSeconds(2));
        } catch (IOException ignored) {
            // The most recent persisted document remains readable during a service outage.
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return true;
    }

    Doc live(Author author) {
        if (!enabled()) {
            return null;
        }
        Doc doc = visible(author);
        return size(doc.content()) > MAX_CHARS ? null : doc;
    }

    private Doc visible(Author author) {
        var response = docs.get(author.ctx(), author.viewer());
        if (response.getBody() instanceof Doc doc) {
            return doc;
        }
        throw response.getStatusCode().value() == 404 ? new Failure(404, "doc not found") : new Failure(500, "failed to load doc");
    }

    String actorName(Author author) {
        if (author.task() != null) {
            return jdbc.sql("SELECT name FROM agent WHERE workspace_id = ? AND id = ?")
                    .param(author.workspace()).param(author.id()).query(String.class).optional().orElse("");
        }
        return jdbc.sql("SELECT COALESCE(NULLIF(name, ''), email) FROM \"user\" WHERE id = ?")
                .param(author.id()).query(String.class).optional().orElse("");
    }

    private ObjectNode request(Author author, String message) {
        var payload = JsonNodeFactory.instance.objectNode();
        payload.putObject("actor").put("type", author.type()).put("id", author.id().toString()).put("name", actorName(author));
        if (!message.isEmpty()) {
            payload.put("message", message);
        }
        if (author.taskId() != null) {
            payload.put("task_id", author.taskId().toString());
        }
        return payload;
    }

    Written write(Author author, Doc doc, Snapshot write, long base) {
        var payload = request(author, write.message()).put("action", write.action());
        if (write.actionRef() != null) {
            payload.put("action_ref", write.actionRef());
        }
        if (write.title() != null) {
            payload.put("title", write.title());
        }
        if (write.content() != null) {
            DocumentMutationContent.checkLength(write.content(), doc.content());
            payload.put("base_revision", base).put("content", write.content());
            if (!write.action().equals("restore")) {
                String previous = base == doc.revision() ? doc.content() : null;
                if (base < doc.revision()) {
                    previous = jdbc.sql(BASE).param("doc_id", doc.id()).param("revision", base)
                            .query(String.class).optional().orElse(null);
                }
                if (previous == null || size(previous) > MAX_CHARS) {
                    throw conflict(doc.id(), base, doc.revision());
                }
                payload.put("base_content", previous);
            }
        }
        return call(author, doc, "write", payload, base);
    }

    Written edit(Author author, Doc doc, List<Edit> edits, String message) {
        var payload = request(author, message);
        var changes = payload.putArray("edits");
        for (var edit : edits) {
            var change = changes.addObject().put("old_text", edit.oldText()).put("new_text", edit.newText());
            if (edit.replaceAll()) {
                change.put("replace_all", true);
            }
        }
        return call(author, doc, "edit", payload, 0);
    }

    private Written call(Author author, Doc doc, String operation, ObjectNode payload, long base) {
        String error = operation.equals("edit") ? "failed to edit doc" : "failed to update doc";
        Result result;
        try {
            var response = send(doc.id(), operation, payload, TIMEOUT);
            if (response.statusCode() >= 500) {
                return null;
            }
            if (response.statusCode() == 404) {
                throw new Failure(404, "doc not found");
            }
            if (!Set.of(200, 409, 413).contains(response.statusCode())) {
                throw new Failure(500, error);
            }
            result = RequestJson.reader(Result.class).with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .readValue(response.body());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new Failure(500, error);
        } catch (IOException e) {
            return null;
        }
        if (result == null || result.status() == null) {
            throw new Failure(500, "failed to update doc");
        }
        String content = result.content() == null ? "" : result.content();
        switch (result.status()) {
            case "ok":
                return new Written(visible(author), result.merged());
            case "stale":
                if (operation.equals("write")) {
                    throw conflict(doc.id(), base, result.revision());
                }
                throw new Failure(500, "failed to update doc");
            case "gone":
                throw new Failure(404, "doc not found");
            case "too_large":
                throw DocumentMutationContent.tooLong(0);
            case "edit_failed":
                EditFailure failure = result.failure() == null ? new EditFailure("not_found", 0, 0) : result.failure();
                throw DocumentMutationLocal.editFailed(result.revision(), content, failure.index(),
                        failure.reason() == null ? "" : failure.reason(), failure.matches());
            case "conflict":
                var body = new HashMap<String, Object>();
                body.put("error", "the change overlaps edits made since its base revision");
                body.put("code", "doc_merge_conflict");
                body.put("conflicts", result.conflicts());
                body.put("actual_revision", result.revision());
                body.put("content", content);
                throw new Failure(409, body);
            default:
                throw new Failure(500, "failed to update doc");
        }
    }

    private HttpResponse<byte[]> send(UUID id, String operation, ObjectNode payload, Duration timeout)
            throws IOException, InterruptedException {
        var request = HttpRequest.newBuilder(URI.create(endpoint + id + "/" + operation)).timeout(timeout)
                .header("Content-Type", "application/json").header("X-Collab-Secret", secret)
                .POST(HttpRequest.BodyPublishers.ofString(payload.toString())).build();
        return client.send(request, response -> new LimitedBody());
    }

    // Apply the collaboration protocol's 16 MiB response limit before accumulating the body.
    private static final class LimitedBody implements HttpResponse.BodySubscriber<byte[]> {
        private final HttpResponse.BodySubscriber<byte[]> delegate = HttpResponse.BodySubscribers.ofByteArray();
        private Flow.Subscription subscription;
        private long remaining = 16L << 20;

        @Override
        public CompletionStage<byte[]> getBody() {
            return delegate.getBody();
        }

        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            this.subscription = subscription;
            delegate.onSubscribe(subscription);
        }

        @Override
        public void onNext(List<ByteBuffer> data) {
            for (var buffer : data) {
                remaining -= buffer.remaining();
                if (remaining < 0) {
                    subscription.cancel();
                    delegate.onError(new IOException("collaboration response too large"));
                    return;
                }
            }
            delegate.onNext(data);
        }

        @Override
        public void onError(Throwable throwable) {
            delegate.onError(throwable);
        }

        @Override
        public void onComplete() {
            delegate.onComplete();
        }
    }
}
