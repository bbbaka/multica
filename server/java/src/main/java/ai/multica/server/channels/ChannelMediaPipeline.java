package ai.multica.server.channels;

import ai.multica.server.channels.ChannelProvider.Inbound;
import ai.multica.server.channels.ChannelProvider.Installation;
import ai.multica.server.channels.ChannelRouter.Outcome;
import ai.multica.server.channels.media.ChannelMediaService;
import ai.multica.server.channels.media.ChannelMediaService.Media;
import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/** Never hold chat or lease database locks while fetching provider media. */
@Component
final class ChannelMediaPipeline {
    private static final Logger LOG = LoggerFactory.getLogger(ChannelMediaPipeline.class);
    private final ChannelMediaService media;
    private final ChannelMediaPromotion promotion;
    private final java.util.concurrent.ExecutorService workers = Executors.newVirtualThreadPerTaskExecutor();
    private final Semaphore slots = new Semaphore(4, true);

    ChannelMediaPipeline(ChannelMediaService media, ChannelMediaPromotion promotion) {
        this.media = media;
        this.promotion = promotion;
    }

    void submit(Installation row, Inbound in, Outcome result) {
        if (in.attachments().isEmpty() || result.message() == null) return;
        long deadline = System.nanoTime() + Duration.ofSeconds(45).toNanos();
        Runnable schedule = () -> workers.submit(() -> resolve(row, in, result, deadline));
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override public void afterCommit() { schedule.run(); }
            });
        } else {
            schedule.run();
        }
    }

    private void resolve(Installation row, Inbound in, Outcome result, long deadline) {
        List<Media> refs = new ArrayList<>();
        boolean acquired = false;
        try {
            acquired = slots.tryAcquire(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
            if (!acquired) return;
            var indexes = new HashMap<String, Integer>();
            for (var file : in.attachments()) {
                if (System.nanoTime() >= deadline) break;
                int index = indexes.merge(file.placeholder(), 1, Integer::sum) - 1;
                var future = workers.submit(file.downloader()::fetch);
                try {
                    var content = future.get(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
                    refs.add(media.upload(row.workspace(), row.id(), result.message(), null, content.name(), content.type(),
                            content.bytes(), file.placeholder(), index));
                } catch (IOException | java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException
                         | RuntimeException ignored) {
                    LOG.warn("Could not resolve {} attachment for message {}", row.platform(), result.message());
                } finally {
                    future.cancel(true);
                }
            }
        } catch (InterruptedException stop) {
            Thread.currentThread().interrupt();
        } finally {
            if (acquired) slots.release();
            String command = in.command().stripLeading();
            int split = command.indexOf('\n');
            String description = split < 0 ? "" : command.substring(split + 1).stripTrailing();
            try {
                media.bind(row.workspace(), result.session(), result.message(), result.sender(), result.issue(),
                        description, command, refs);
            } catch (RuntimeException failed) {
                LOG.warn("Could not attach {} media to message {}", row.platform(), result.message());
            }
            try {
                promotion.ready(row.workspace(), result);
            } catch (RuntimeException failed) {
                LOG.warn("Channel media promotion deferred until deadline for message {}", result.message());
            }
        }
    }

    @PreDestroy
    void close() {
        workers.shutdownNow();
    }
}
