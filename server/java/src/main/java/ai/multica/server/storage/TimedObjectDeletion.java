package ai.multica.server.storage;

import java.io.IOException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Bound each cleanup attempt independently of the storage client's own network timeouts. */
public final class TimedObjectDeletion {
    private TimedObjectDeletion() {}

    public static void delete(ObjectStorage storage, String key, boolean includeThumbnail) throws IOException, InterruptedException {
        if (key == null || key.isBlank()) throw new IOException("Missing object key");
        var deletion = new FutureTask<Void>(() -> {
            storage.deleteObject(key);
            if (includeThumbnail) {
                var thumbnail = ThumbnailService.thumbnailKey(key);
                if (thumbnail.isPresent()) storage.deleteObject(thumbnail.get());
            }
            return null;
        });
        Thread.ofVirtual().name("storage-delete").start(deletion);
        try {
            deletion.get(30, TimeUnit.SECONDS);
        } catch (ExecutionException | TimeoutException e) {
            throw new IOException("Object deletion failed", e);
        } finally {
            deletion.cancel(true);
        }
    }
}
