package ai.multica.server.storage;

import java.io.IOException;
import java.io.InputStream;
import java.nio.channels.SeekableByteChannel;
import java.time.Duration;
import java.util.List;
import java.util.UUID;

/**
 * Unified object storage abstraction backed by either local disk ({@link LocalObjectStorage})
 * or S3 / S3-compatible object storage ({@link S3ObjectStorage}).
 */
public interface ObjectStorage {
    String WORKSPACE_OBJECTS_ROOT = "workspaces/";

    static String workspacePrefix(String workspaceId) {
        return WORKSPACE_OBJECTS_ROOT + workspaceId + "/";
    }

    static String workspacePrefix(UUID workspaceId) {
        return WORKSPACE_OBJECTS_ROOT + workspaceId + "/";
    }

    boolean isLocal();

    String cdnDomain();

    String objectUrl(String key);

    String keyFromUrl(String rawUrl);

    String upload(String key, byte[] data, String contentType, String filename) throws IOException;

    /**
     * Opens a seekable byte channel for {@code key} when supported ({@link LocalObjectStorage}),
     * or returns {@code null} for non-seekable remote stores ({@link S3ObjectStorage}).
     */
    SeekableByteChannel openSeekable(String key) throws IOException;

    InputStream openStream(String key) throws IOException;

    void deleteObject(String key) throws IOException;

    void deleteObjects(List<String> keys) throws IOException;

    List<String> listKeys(String prefix) throws IOException;

    /**
     * Deletes every object whose key begins with {@code prefix}.
     * Requires {@code prefix.endsWith("/") && !"/".equals(prefix)}.
     */
    void deletePrefix(String prefix) throws IOException;

    boolean supportsPresign();

    String presignGet(String key, Duration ttl, String responseContentDisposition) throws IOException;

    default String presignGet(String key, Duration ttl) throws IOException {
        return presignGet(key, ttl, "");
    }
}
