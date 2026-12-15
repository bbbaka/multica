package ai.multica.server;

import java.io.IOException;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;

/** Bound provider responses before decoding, including bodies streamed without a Content-Length. */
public final class ProviderResponses {
    private ProviderResponses() {}

    public static HttpResponse.BodyHandler<byte[]> bounded(int bytes, Duration timeout) {
        return ignored -> new HttpResponse.BodySubscriber<>() {
            private final HttpResponse.BodySubscriber<byte[]> delegate = HttpResponse.BodySubscribers.ofByteArray();
            private Flow.Subscription stream;
            private long remaining = bytes;

            @Override
            public CompletionStage<byte[]> getBody() {
                return delegate.getBody();
            }

            @Override
            public void onSubscribe(Flow.Subscription subscription) {
                stream = subscription;
                delegate.getBody().toCompletableFuture().orTimeout(timeout.toMillis(), TimeUnit.MILLISECONDS)
                        .whenComplete((bytes, error) -> {
                            if (error != null) subscription.cancel();
                        });
                delegate.onSubscribe(subscription);
            }

            @Override
            public void onNext(List<ByteBuffer> chunks) {
                for (ByteBuffer chunk : chunks) {
                    remaining -= chunk.remaining();
                    if (remaining < 0) {
                        stream.cancel();
                        delegate.onError(new IOException("Provider response too large"));
                        return;
                    }
                }
                delegate.onNext(chunks);
            }

            @Override public void onError(Throwable error) { delegate.onError(error); }
            @Override public void onComplete() { delegate.onComplete(); }
        };
    }
}
