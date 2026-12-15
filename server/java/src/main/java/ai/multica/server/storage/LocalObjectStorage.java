package ai.multica.server.storage;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardCopyOption.ATOMIC_MOVE;
import static java.nio.file.StandardCopyOption.REPLACE_EXISTING;
import static java.nio.file.StandardOpenOption.CREATE_NEW;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;

import ai.multica.server.GoJson;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.SeekableByteChannel;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.DirectoryStream;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.SecureDirectoryStream;
import java.nio.file.attribute.BasicFileAttributeView;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.env.Environment;

/**
 * Local-filesystem {@link ObjectStorage} using {@link SecureDirectoryStream} + {@code NOFOLLOW_LINKS}
 * (with a {@code NOFOLLOW_LINKS} + inode-verified fallback on JDK platforms such as macOS where
 * {@code Files.newDirectoryStream} returns a non-secure {@code UnixDirectoryStream}) to defend against
 * path traversal and symlink escapes across reads, atomic writes, and deletes.
 */
public final class LocalObjectStorage implements ObjectStorage {
    private static final Logger LOG = LoggerFactory.getLogger(LocalObjectStorage.class);
    private static final String META_SUFFIX = ".meta.json";
    private static final String TEMP_SUFFIX = ".tmp";
    private static final FileAttribute<Set<PosixFilePermission>> MODE_0644 =
            PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-r--r--"));

    @FunctionalInterface
    interface DirectoryOpener {
        DirectoryStream<Path> open(Path dir) throws IOException;
    }

    private final Path root;
    private final String baseUrl;
    private final String cdnDomain;
    private final DirectoryOpener directoryOpener;

    public LocalObjectStorage(Path uploadDir, String baseUrl) {
        this(uploadDir, baseUrl, Files::newDirectoryStream);
    }

    LocalObjectStorage(Path uploadDir, String baseUrl, DirectoryOpener directoryOpener) {
        Objects.requireNonNull(uploadDir, "uploadDir");
        this.root = uploadDir.toAbsolutePath().normalize();
        this.baseUrl = baseUrl == null ? "" : stripTrailingSlashes(baseUrl.strip());
        this.cdnDomain = parseHostname(this.baseUrl);
        this.directoryOpener = Objects.requireNonNull(directoryOpener, "directoryOpener");
        try {
            if (Files.exists(this.root, NOFOLLOW_LINKS)) {
                BasicFileAttributes attrs = Files.readAttributes(this.root, BasicFileAttributes.class, NOFOLLOW_LINKS);
                if (!attrs.isDirectory()) {
                    throw new IOException("upload root is not a real directory: " + this.root);
                }
            } else {
                Files.createDirectories(this.root);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("failed to initialize local upload directory: " + this.root, e);
        }
    }

    public static LocalObjectStorage fromEnvironment(Environment env) {
        String dir = env.getProperty("LOCAL_UPLOAD_DIR", "").strip();
        Path uploadDir = Path.of(dir.isEmpty() ? "./data/uploads" : dir);
        String baseUrl = env.getProperty("LOCAL_UPLOAD_BASE_URL", "");
        return new LocalObjectStorage(uploadDir, baseUrl);
    }

    public Path rootDir() {
        return root;
    }

    @Override
    public boolean isLocal() {
        return true;
    }

    @Override
    public String cdnDomain() {
        return cdnDomain;
    }

    @Override
    public String objectUrl(String key) {
        if (!baseUrl.isEmpty()) {
            return baseUrl + "/uploads/" + key;
        }
        return "/uploads/" + key;
    }

    @Override
    public String keyFromUrl(String rawUrl) {
        if (rawUrl == null || rawUrl.isEmpty()) {
            return "";
        }
        String url = rawUrl;
        if (!baseUrl.isEmpty() && url.startsWith(baseUrl)) {
            url = url.substring(baseUrl.length());
        }
        String prefix = "/uploads/";
        int idx = url.indexOf(prefix);
        if (idx >= 0) {
            return url.substring(idx + prefix.length());
        }
        int slash = url.lastIndexOf('/');
        if (slash >= 0) {
            return url.substring(slash + 1);
        }
        return url;
    }

    @Override
    public String upload(String key, byte[] data, String contentType, String filename) throws IOException {
        Objects.requireNonNull(data, "data");
        Path path = validateObjectKey(key);
        executeRoot(
                rootStream -> descendCreating(rootStream, root, path, (directory, name) -> {
                    writeAtomicSecure(directory, name, data);
                    if (filename != null && !filename.isEmpty()) {
                        Path metaName = Path.of(name + META_SUFFIX);
                        byte[] metaBytes = serializeMetaJson(filename, contentType == null ? "" : contentType);
                        try {
                            writeAtomicSecure(directory, metaName, metaBytes);
                        } catch (IOException e) {
                            LOG.warn("Local storage metadata sidecar write failed for key {}", key, e);
                        }
                    }
                    return null;
                }),
                () -> {
                    Path parentDir = resolveDirectoryNoFollow(path.getParent(), true);
                    Path name = path.getFileName();
                    writeAtomicNoFollow(parentDir, name, data);
                    if (filename != null && !filename.isEmpty()) {
                        Path metaName = Path.of(name + META_SUFFIX);
                        byte[] metaBytes = serializeMetaJson(filename, contentType == null ? "" : contentType);
                        try {
                            writeAtomicNoFollow(parentDir, metaName, metaBytes);
                        } catch (IOException e) {
                            LOG.warn("Local storage metadata sidecar write failed for key {}", key, e);
                        }
                    }
                    return null;
                });
        return objectUrl(key);
    }

    @Override
    public SeekableByteChannel openSeekable(String key) throws IOException {
        Path path = validateObjectKey(key);
        return executeRoot(
                rootStream -> descendExisting(rootStream, path, false, (directory, name) -> {
                    BasicFileAttributes attrs = directory
                            .getFileAttributeView(name, BasicFileAttributeView.class, NOFOLLOW_LINKS)
                            .readAttributes();
                    if (!attrs.isRegularFile()) {
                        throw new IOException("invalid object type for key: " + key);
                    }
                    return directory.newByteChannel(name, Set.of(READ, NOFOLLOW_LINKS));
                }),
                () -> {
                    List<Object> beforeKeys = snapshotAncestorFileKeys(path.getParent());
                    Path target = root.resolve(path);
                    BasicFileAttributes attrs = Files.readAttributes(target, BasicFileAttributes.class, NOFOLLOW_LINKS);
                    if (!attrs.isRegularFile()) {
                        throw new IOException("invalid object type for key: " + key);
                    }
                    SeekableByteChannel ch = Files.newByteChannel(target, Set.of(READ, NOFOLLOW_LINKS));
                    try {
                        verifyAncestorFileKeysUnchanged(path.getParent(), beforeKeys);
                        return ch;
                    } catch (IOException e) {
                        ch.close();
                        throw e;
                    }
                });
    }

    @Override
    public InputStream openStream(String key) throws IOException {
        return Channels.newInputStream(openSeekable(key));
    }

    @Override
    public void deleteObject(String key) throws IOException {
        if (key == null || key.isEmpty()) {
            return;
        }
        Path path = validateObjectKey(key);
        executeRoot(
                rootStream -> descendExisting(rootStream, path, true, (directory, name) -> {
                    deleteRegularIfPresentSecure(directory, name);
                    deleteRegularIfPresentSecure(directory, Path.of(name + META_SUFFIX));
                    deleteRegularIfPresentSecure(directory, Path.of("." + name + TEMP_SUFFIX));
                    return null;
                }),
                () -> {
                    Path parentDir = resolveExistingDirectoryOrNullNoFollow(path.getParent());
                    if (parentDir == null) {
                        return null;
                    }
                    Path name = path.getFileName();
                    deleteRegularIfPresentNoFollow(parentDir, name);
                    deleteRegularIfPresentNoFollow(parentDir, Path.of(name + META_SUFFIX));
                    deleteRegularIfPresentNoFollow(parentDir, Path.of("." + name + TEMP_SUFFIX));
                    return null;
                });
    }

    @Override
    public void deleteObjects(List<String> keys) throws IOException {
        if (keys == null || keys.isEmpty()) {
            return;
        }
        Set<Path> parentDirs = new HashSet<>();
        for (String key : keys) {
            if (key == null || key.isEmpty()) {
                continue;
            }
            Path path = validateObjectKey(key);
            deleteObject(key);
            if (path.getNameCount() > 1) {
                parentDirs.add(path.getParent());
            }
        }
        if (!parentDirs.isEmpty()) {
            pruneEmptyDirectories(parentDirs);
        }
    }

    @Override
    public List<String> listKeys(String prefix) throws IOException {
        String normalizedPrefix = prefix == null ? "" : prefix;
        Path dirPrefix = validateListingPrefix(normalizedPrefix);
        List<String> keys = new ArrayList<>();
        executeRoot(
                rootStream -> {
                    if (dirPrefix == null) {
                        collectLogicalKeysSecure(rootStream, "", normalizedPrefix, keys);
                    } else {
                        descendToDirectoryIfPresent(rootStream, dirPrefix, (subStream, relPrefix) -> {
                            collectLogicalKeysSecure(subStream, relPrefix, normalizedPrefix, keys);
                        });
                    }
                    return null;
                },
                () -> {
                    if (dirPrefix == null) {
                        verifyRootDirectoryNoFollow();
                        collectLogicalKeysNoFollow(root, "", normalizedPrefix, keys);
                    } else {
                        Path subDir = resolveExistingDirectoryOrNullNoFollow(dirPrefix);
                        if (subDir != null) {
                            String relPrefix = toSlashPath(dirPrefix) + "/";
                            collectLogicalKeysNoFollow(subDir, relPrefix, normalizedPrefix, keys);
                        }
                    }
                    return null;
                });
        Collections.sort(keys);
        return keys;
    }

    @Override
    public void deletePrefix(String prefix) throws IOException {
        if (prefix == null || "/".equals(prefix) || !prefix.endsWith("/")) {
            throw new IllegalArgumentException("delete prefix: refusing prefix \"" + prefix + "\"");
        }
        String dirPart = prefix.substring(0, prefix.length() - 1);
        Path dirPath = validateDirectoryPath(dirPart);
        executeRoot(
                rootStream -> {
                    deleteDirectorySubtreeIfPresentSecure(rootStream, dirPath);
                    return null;
                },
                () -> {
                    Path targetDir = resolveExistingDirectoryOrNullNoFollow(dirPath);
                    if (targetDir != null) {
                        purgeDirectoryNoFollow(targetDir);
                        try {
                            Files.deleteIfExists(targetDir);
                        } catch (DirectoryNotEmptyException ignored) {
                            // Concurrent writers repopulated directory.
                        }
                    }
                    return null;
                });
        if (dirPath.getNameCount() > 1) {
            pruneEmptyDirectories(Set.of(dirPath.getParent()));
        }
    }

    @Override
    public boolean supportsPresign() {
        return false;
    }

    @Override
    public String presignGet(String key, Duration ttl, String responseContentDisposition) {
        throw new UnsupportedOperationException("local storage does not support presigned URLs");
    }

    @FunctionalInterface
    private interface SecureRootOperation<T> {
        T apply(SecureDirectoryStream<Path> rootStream) throws IOException;
    }

    @FunctionalInterface
    private interface FallbackOperation<T> {
        T run() throws IOException;
    }

    @FunctionalInterface
    private interface LeafOperation<T> {
        T apply(SecureDirectoryStream<Path> directory, Path name) throws IOException;
    }

    @FunctionalInterface
    private interface DirConsumer {
        void accept(SecureDirectoryStream<Path> directory, String relativeSlashPrefix) throws IOException;
    }

    private <T> T executeRoot(SecureRootOperation<T> secureOp, FallbackOperation<T> fallbackOp) throws IOException {
        if (root.getParent() == null) {
            throw new IOException("invalid local storage root");
        }
        try (DirectoryStream<Path> parent = directoryOpener.open(root.getParent())) {
            if (parent instanceof SecureDirectoryStream<Path> secure) {
                BasicFileAttributes rootAttrs = readAttributesOrNull(secure, root.getFileName());
                if (rootAttrs == null || !rootAttrs.isDirectory()) {
                    throw new IOException("local storage root is not a real directory");
                }
                try (SecureDirectoryStream<Path> directory =
                        secure.newDirectoryStream(root.getFileName(), NOFOLLOW_LINKS)) {
                    return secureOp.apply(directory);
                }
            }
        }
        return fallbackOp.run();
    }

    private static <T> T descendCreating(
            SecureDirectoryStream<Path> dir,
            Path currentFsPath,
            Path path,
            LeafOperation<T> operation) throws IOException {
        int count = path.getNameCount();
        if (count == 1) {
            return operation.apply(dir, path.getFileName());
        }
        Path segment = path.getName(0);
        BasicFileAttributes attrs = readAttributesOrNull(dir, segment);
        if (attrs == null) {
            verifySameDirectory(dir, currentFsPath);
            try {
                Files.createDirectory(currentFsPath.resolve(segment));
            } catch (FileAlreadyExistsException ignored) {
                // Concurrent creation; verified below with NOFOLLOW_LINKS.
            }
            attrs = readAttributesOrNull(dir, segment);
        }
        if (attrs == null || !attrs.isDirectory()) {
            throw new IOException("non-directory component in storage path: " + segment);
        }
        try (var child = dir.newDirectoryStream(segment, NOFOLLOW_LINKS)) {
            return descendCreating(child, currentFsPath.resolve(segment), path.subpath(1, count), operation);
        }
    }

    private static <T> T descendExisting(
            SecureDirectoryStream<Path> dir,
            Path path,
            boolean ignoreMissingDir,
            LeafOperation<T> operation) throws IOException {
        int count = path.getNameCount();
        if (count == 1) {
            return operation.apply(dir, path.getFileName());
        }
        Path segment = path.getName(0);
        BasicFileAttributes attrs = readAttributesOrNull(dir, segment);
        if (attrs == null) {
            if (ignoreMissingDir) {
                return null;
            }
            throw new NoSuchFileException(path.toString());
        }
        if (!attrs.isDirectory()) {
            throw new IOException("non-directory component in storage path: " + segment);
        }
        try (var child = dir.newDirectoryStream(segment, NOFOLLOW_LINKS)) {
            return descendExisting(child, path.subpath(1, count), ignoreMissingDir, operation);
        }
    }

    private static void descendToDirectoryIfPresent(
            SecureDirectoryStream<Path> dir,
            Path dirPath,
            DirConsumer consumer) throws IOException {
        SecureDirectoryStream<Path> current = dir;
        List<SecureDirectoryStream<Path>> opened = new ArrayList<>();
        StringBuilder rel = new StringBuilder();
        try {
            for (Path segment : dirPath) {
                BasicFileAttributes attrs = readAttributesOrNull(current, segment);
                if (attrs == null) {
                    return;
                }
                if (!attrs.isDirectory()) {
                    throw new IOException("non-directory component in prefix: " + segment);
                }
                current = current.newDirectoryStream(segment, NOFOLLOW_LINKS);
                opened.add(current);
                rel.append(segment).append('/');
            }
            consumer.accept(current, rel.toString());
        } finally {
            for (int i = opened.size() - 1; i >= 0; i--) {
                opened.get(i).close();
            }
        }
    }

    private static void collectLogicalKeysSecure(
            SecureDirectoryStream<Path> dir,
            String currentPrefix,
            String requiredPrefix,
            List<String> out) throws IOException {
        for (Path entry : dir) {
            Path name = entry.getFileName();
            String nameStr = name.toString();
            BasicFileAttributes attrs = readAttributesOrNull(dir, name);
            if (attrs == null) {
                continue;
            }
            String candidateKey = currentPrefix + nameStr;
            if (attrs.isDirectory()) {
                String dirPrefix = candidateKey + "/";
                if (!dirPrefix.startsWith(requiredPrefix) && !requiredPrefix.startsWith(dirPrefix)) {
                    continue;
                }
                try (var child = dir.newDirectoryStream(name, NOFOLLOW_LINKS)) {
                    collectLogicalKeysSecure(child, dirPrefix, requiredPrefix, out);
                }
            } else if (attrs.isRegularFile()) {
                if (candidateKey.startsWith(requiredPrefix) && !isInternalFileName(nameStr)) {
                    out.add(candidateKey);
                }
            }
        }
    }

    private static void collectLogicalKeysNoFollow(
            Path dir, String currentPrefix, String requiredPrefix, List<String> out) throws IOException {
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(dir)) {
            for (Path entry : entries) {
                String nameStr = entry.getFileName().toString();
                BasicFileAttributes attrs = readAttributesOrNullNoFollow(entry);
                if (attrs == null) {
                    continue;
                }
                String candidateKey = currentPrefix + nameStr;
                if (attrs.isDirectory()) {
                    String dirPrefix = candidateKey + "/";
                    if (!dirPrefix.startsWith(requiredPrefix) && !requiredPrefix.startsWith(dirPrefix)) {
                        continue;
                    }
                    collectLogicalKeysNoFollow(entry, dirPrefix, requiredPrefix, out);
                } else if (attrs.isRegularFile()) {
                    if (candidateKey.startsWith(requiredPrefix) && !isInternalFileName(nameStr)) {
                        out.add(candidateKey);
                    }
                }
            }
        }
    }

    private static void deleteDirectorySubtreeIfPresentSecure(SecureDirectoryStream<Path> dir, Path dirPath)
            throws IOException {
        int count = dirPath.getNameCount();
        Path segment = dirPath.getName(0);
        BasicFileAttributes attrs = readAttributesOrNull(dir, segment);
        if (attrs == null) {
            return;
        }
        if (!attrs.isDirectory()) {
            throw new IOException("refusing to delete non-directory prefix component: " + segment);
        }
        if (count > 1) {
            try (var child = dir.newDirectoryStream(segment, NOFOLLOW_LINKS)) {
                deleteDirectorySubtreeIfPresentSecure(child, dirPath.subpath(1, count));
            }
            return;
        }
        try (var target = dir.newDirectoryStream(segment, NOFOLLOW_LINKS)) {
            purgeAllEntriesInDirectorySecure(target);
        }
        try {
            dir.deleteDirectory(segment);
        } catch (NoSuchFileException | DirectoryNotEmptyException ignored) {
            // Concurrent activity may have already removed or repopulated the directory.
        }
    }

    private static void purgeAllEntriesInDirectorySecure(SecureDirectoryStream<Path> dir) throws IOException {
        for (Path entry : dir) {
            Path name = entry.getFileName();
            BasicFileAttributes attrs = readAttributesOrNull(dir, name);
            if (attrs == null) {
                continue;
            }
            if (attrs.isDirectory()) {
                try (var child = dir.newDirectoryStream(name, NOFOLLOW_LINKS)) {
                    purgeAllEntriesInDirectorySecure(child);
                }
                try {
                    dir.deleteDirectory(name);
                } catch (NoSuchFileException ignored) {
                    // Already removed.
                }
            } else if (attrs.isRegularFile()) {
                try {
                    dir.deleteFile(name);
                } catch (NoSuchFileException ignored) {
                    // Already removed.
                }
            } else {
                throw new IOException("refusing to delete symlink or special file: " + name);
            }
        }
    }

    private static void purgeDirectoryNoFollow(Path dir) throws IOException {
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(dir)) {
            for (Path entry : entries) {
                BasicFileAttributes attrs = readAttributesOrNullNoFollow(entry);
                if (attrs == null) {
                    continue;
                }
                if (attrs.isDirectory()) {
                    purgeDirectoryNoFollow(entry);
                    try {
                        Files.deleteIfExists(entry);
                    } catch (DirectoryNotEmptyException ignored) {
                        // Repopulated concurrently.
                    }
                } else if (attrs.isRegularFile()) {
                    Files.deleteIfExists(entry);
                } else {
                    throw new IOException("refusing to delete symlink or special file: " + entry.getFileName());
                }
            }
        }
    }

    private void pruneEmptyDirectories(Set<Path> leafDirs) throws IOException {
        Set<Path> allCandidates = new HashSet<>();
        for (Path dir : leafDirs) {
            for (Path cur = dir; cur != null && cur.getNameCount() > 0; cur = cur.getParent()) {
                allCandidates.add(cur);
            }
        }
        List<Path> ordered = new ArrayList<>(allCandidates);
        ordered.sort(Comparator.comparingInt(Path::getNameCount).reversed());

        executeRoot(
                rootStream -> {
                    for (Path dirPath : ordered) {
                        descendExisting(rootStream, dirPath, true, (parentDir, dirName) -> {
                            BasicFileAttributes attrs = readAttributesOrNull(parentDir, dirName);
                            if (attrs != null && attrs.isDirectory()) {
                                try {
                                    parentDir.deleteDirectory(dirName);
                                } catch (DirectoryNotEmptyException | NoSuchFileException ignored) {
                                    // Stop pruning non-empty directories.
                                }
                            }
                            return null;
                        });
                    }
                    return null;
                },
                () -> {
                    for (Path dirPath : ordered) {
                        Path target = resolveExistingDirectoryOrNullNoFollow(dirPath);
                        if (target != null) {
                            try {
                                Files.deleteIfExists(target);
                            } catch (DirectoryNotEmptyException ignored) {
                                // Stop pruning non-empty directories.
                            }
                        }
                    }
                    return null;
                });
    }

    private static void writeAtomicSecure(SecureDirectoryStream<Path> directory, Path name, byte[] data)
            throws IOException {
        BasicFileAttributes existing = readAttributesOrNull(directory, name);
        if (existing != null && !existing.isRegularFile()) {
            throw new IOException("refusing to overwrite non-regular file: " + name);
        }
        Path temporary = Path.of("." + name + "-" + UUID.randomUUID() + TEMP_SUFFIX);
        boolean created = false;
        try {
            try (SeekableByteChannel channel =
                    directory.newByteChannel(temporary, Set.of(CREATE_NEW, WRITE, NOFOLLOW_LINKS), MODE_0644)) {
                created = true;
                ByteBuffer buffer = ByteBuffer.wrap(data);
                while (buffer.hasRemaining()) {
                    channel.write(buffer);
                }
            }
            BasicFileAttributes beforeMove = readAttributesOrNull(directory, name);
            if (beforeMove != null && !beforeMove.isRegularFile()) {
                throw new IOException("refusing to overwrite non-regular file: " + name);
            }
            directory.move(temporary, directory, name);
            created = false;
        } finally {
            if (created) {
                try {
                    directory.deleteFile(temporary);
                } catch (IOException ignored) {
                    // Best-effort temp cleanup.
                }
            }
        }
    }

    private void writeAtomicNoFollow(Path directory, Path name, byte[] data) throws IOException {
        Path dest = directory.resolve(name);
        BasicFileAttributes existing = readAttributesOrNullNoFollow(dest);
        if (existing != null && !existing.isRegularFile()) {
            throw new IOException("refusing to overwrite non-regular file: " + name);
        }
        Path relParent = root.relativize(directory);
        List<Object> beforeKeys = snapshotAncestorFileKeys(relParent.toString().isEmpty() ? null : relParent);
        Path temporary = directory.resolve("." + name + "-" + UUID.randomUUID() + TEMP_SUFFIX);
        boolean created = false;
        try {
            try (SeekableByteChannel channel =
                    Files.newByteChannel(temporary, Set.of(CREATE_NEW, WRITE, NOFOLLOW_LINKS), MODE_0644)) {
                created = true;
                ByteBuffer buffer = ByteBuffer.wrap(data);
                while (buffer.hasRemaining()) {
                    channel.write(buffer);
                }
            }
            verifyAncestorFileKeysUnchanged(relParent.toString().isEmpty() ? null : relParent, beforeKeys);
            BasicFileAttributes beforeMove = readAttributesOrNullNoFollow(dest);
            if (beforeMove != null && !beforeMove.isRegularFile()) {
                throw new IOException("refusing to overwrite non-regular file: " + name);
            }
            Files.move(temporary, dest, ATOMIC_MOVE, REPLACE_EXISTING);
            created = false;
        } finally {
            if (created) {
                try {
                    Files.deleteIfExists(temporary);
                } catch (IOException ignored) {
                    // Best-effort temp cleanup.
                }
            }
        }
    }

    private Path resolveDirectoryNoFollow(Path relativeDir, boolean createIfMissing) throws IOException {
        verifyRootDirectoryNoFollow();
        if (relativeDir == null) {
            return root;
        }
        Path current = root;
        for (Path segment : relativeDir) {
            current = current.resolve(segment);
            BasicFileAttributes attrs = readAttributesOrNullNoFollow(current);
            if (attrs == null) {
                if (!createIfMissing) {
                    throw new NoSuchFileException(current.toString());
                }
                try {
                    Files.createDirectory(current);
                } catch (FileAlreadyExistsException ignored) {
                    // Concurrent creation; verified below with NOFOLLOW_LINKS.
                }
                attrs = readAttributesOrNullNoFollow(current);
            }
            if (attrs == null || !attrs.isDirectory()) {
                throw new IOException("non-directory component in storage path: " + segment);
            }
        }
        return current;
    }

    private Path resolveExistingDirectoryOrNullNoFollow(Path relativeDir) throws IOException {
        verifyRootDirectoryNoFollow();
        if (relativeDir == null) {
            return root;
        }
        Path current = root;
        for (Path segment : relativeDir) {
            current = current.resolve(segment);
            BasicFileAttributes attrs = readAttributesOrNullNoFollow(current);
            if (attrs == null) {
                return null;
            }
            if (!attrs.isDirectory()) {
                throw new IOException("non-directory component in storage path: " + segment);
            }
        }
        return current;
    }

    private void verifyRootDirectoryNoFollow() throws IOException {
        BasicFileAttributes attrs = readAttributesOrNullNoFollow(root);
        if (attrs == null || !attrs.isDirectory()) {
            throw new IOException("local storage root is not a real directory");
        }
    }

    private List<Object> snapshotAncestorFileKeys(Path relativeDir) throws IOException {
        List<Object> keys = new ArrayList<>();
        BasicFileAttributes rootAttrs = Files.readAttributes(root, BasicFileAttributes.class, NOFOLLOW_LINKS);
        if (!rootAttrs.isDirectory()) {
            throw new IOException("local storage root is not a real directory");
        }
        keys.add(rootAttrs.fileKey());
        if (relativeDir != null) {
            Path cur = root;
            for (Path segment : relativeDir) {
                cur = cur.resolve(segment);
                BasicFileAttributes attrs = Files.readAttributes(cur, BasicFileAttributes.class, NOFOLLOW_LINKS);
                if (!attrs.isDirectory()) {
                    throw new IOException("non-directory component in storage path: " + segment);
                }
                keys.add(attrs.fileKey());
            }
        }
        return keys;
    }

    private void verifyAncestorFileKeysUnchanged(Path relativeDir, List<Object> expectedKeys) throws IOException {
        List<Object> currentKeys = snapshotAncestorFileKeys(relativeDir);
        if (currentKeys.size() != expectedKeys.size()) {
            throw new IOException("directory hierarchy changed concurrently");
        }
        for (int i = 0; i < expectedKeys.size(); i++) {
            Object k1 = expectedKeys.get(i);
            Object k2 = currentKeys.get(i);
            if (k1 != null && k2 != null && !k1.equals(k2)) {
                throw new IOException("directory inode changed concurrently");
            }
        }
    }

    private static void deleteRegularIfPresentSecure(SecureDirectoryStream<Path> directory, Path target)
            throws IOException {
        BasicFileAttributes attrs = readAttributesOrNull(directory, target);
        if (attrs == null) {
            return;
        }
        if (!attrs.isRegularFile()) {
            throw new IOException("refusing to delete non-regular file: " + target);
        }
        try {
            directory.deleteFile(target);
        } catch (NoSuchFileException ignored) {
            // Concurrent removal is idempotent.
        }
    }

    private static void deleteRegularIfPresentNoFollow(Path directory, Path name) throws IOException {
        Path target = directory.resolve(name);
        BasicFileAttributes attrs = readAttributesOrNullNoFollow(target);
        if (attrs == null) {
            return;
        }
        if (!attrs.isRegularFile()) {
            throw new IOException("refusing to delete non-regular file: " + name);
        }
        Files.deleteIfExists(target);
    }

    private static BasicFileAttributes readAttributesOrNull(SecureDirectoryStream<Path> directory, Path name)
            throws IOException {
        try {
            return directory.getFileAttributeView(name, BasicFileAttributeView.class, NOFOLLOW_LINKS).readAttributes();
        } catch (NoSuchFileException e) {
            return null;
        }
    }

    private static BasicFileAttributes readAttributesOrNullNoFollow(Path path) throws IOException {
        try {
            return Files.readAttributes(path, BasicFileAttributes.class, NOFOLLOW_LINKS);
        } catch (NoSuchFileException e) {
            return null;
        }
    }

    private static void verifySameDirectory(SecureDirectoryStream<Path> pinned, Path fsPath) throws IOException {
        BasicFileAttributes pinnedAttrs = pinned.getFileAttributeView(BasicFileAttributeView.class).readAttributes();
        BasicFileAttributes pathAttrs = Files.readAttributes(fsPath, BasicFileAttributes.class, NOFOLLOW_LINKS);
        if (!pathAttrs.isDirectory()) {
            throw new IOException("directory swapped with non-directory: " + fsPath);
        }
        Object k1 = pinnedAttrs.fileKey();
        Object k2 = pathAttrs.fileKey();
        if (k1 != null && k2 != null && !k1.equals(k2)) {
            throw new IOException("directory inode mismatch during mkdir: " + fsPath);
        }
    }

    private static String toSlashPath(Path rel) {
        var sb = new StringBuilder();
        for (int i = 0; i < rel.getNameCount(); i++) {
            if (i > 0) {
                sb.append('/');
            }
            sb.append(rel.getName(i));
        }
        return sb.toString();
    }

    private static Path validateObjectKey(String key) throws IOException {
        if (key == null || key.isEmpty() || key.contains("\\") || key.contains("\0")
                || key.startsWith("/") || key.endsWith("/") || key.contains("//")) {
            throw new IOException("invalid storage key");
        }
        Path path;
        try {
            path = Path.of(key);
        } catch (InvalidPathException e) {
            throw new IOException("invalid storage key", e);
        }
        if (path.isAbsolute() || path.getNameCount() == 0 || path.getNameCount() > 128) {
            throw new IOException("invalid storage key");
        }
        for (Path part : path) {
            String raw = part.toString();
            if (".".equals(raw) || "..".equals(raw) || isInternalFileName(raw)) {
                throw new IOException("invalid storage key");
            }
        }
        return path;
    }

    private static Path validateDirectoryPath(String dirKey) throws IOException {
        if (dirKey == null || dirKey.isEmpty() || dirKey.contains("\\") || dirKey.contains("\0")
                || dirKey.startsWith("/") || dirKey.endsWith("/") || dirKey.contains("//")) {
            throw new IOException("invalid storage prefix");
        }
        Path path;
        try {
            path = Path.of(dirKey);
        } catch (InvalidPathException e) {
            throw new IOException("invalid storage prefix", e);
        }
        if (path.isAbsolute() || path.getNameCount() == 0 || path.getNameCount() > 128) {
            throw new IOException("invalid storage prefix");
        }
        for (Path part : path) {
            String raw = part.toString();
            if (".".equals(raw) || "..".equals(raw)) {
                throw new IOException("invalid storage prefix");
            }
        }
        return path;
    }

    private static Path validateListingPrefix(String prefix) throws IOException {
        if (prefix.isEmpty()) {
            return null;
        }
        if (prefix.contains("\\") || prefix.contains("\0") || prefix.startsWith("/") || prefix.contains("//")) {
            throw new IOException("invalid storage prefix");
        }
        String check = prefix.endsWith("/") ? prefix.substring(0, prefix.length() - 1) : prefix;
        if (!check.isEmpty()) {
            for (String seg : check.split("/", -1)) {
                if (".".equals(seg) || "..".equals(seg)) {
                    throw new IOException("invalid storage prefix");
                }
            }
        }
        int lastSlash = prefix.lastIndexOf('/');
        if (lastSlash < 0) {
            return null;
        }
        String dirPart = prefix.substring(0, lastSlash);
        return dirPart.isEmpty() ? null : validateDirectoryPath(dirPart);
    }

    private static boolean isInternalFileName(String name) {
        String lower = name.toLowerCase(Locale.ROOT);
        return lower.endsWith(META_SUFFIX) || (name.startsWith(".") && lower.endsWith(TEMP_SUFFIX));
    }

    private static byte[] serializeMetaJson(String filename, String contentType) {
        String json = "{\"filename\":\"" + escapeJsonString(filename)
                + "\",\"content_type\":\"" + escapeJsonString(contentType) + "\"}";
        return GoJson.htmlSafe(json).getBytes(UTF_8);
    }

    private static String escapeJsonString(String value) {
        var sb = new StringBuilder(value.length());
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\b' -> sb.append("\\b");
                case '\f' -> sb.append("\\f");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (c < 0x20) {
                        sb.append(String.format(Locale.ROOT, "\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        return sb.toString();
    }

    private static String stripTrailingSlashes(String s) {
        int end = s.length();
        while (end > 0 && s.charAt(end - 1) == '/') {
            end--;
        }
        return s.substring(0, end);
    }

    private static String parseHostname(String rawUrl) {
        if (rawUrl == null || rawUrl.isEmpty()) {
            return "";
        }
        try {
            URI uri = URI.create(rawUrl);
            String host = uri.getHost();
            if (host == null) {
                return "";
            }
            if (host.startsWith("[") && host.endsWith("]")) {
                return host.substring(1, host.length() - 1);
            }
            return host;
        } catch (IllegalArgumentException e) {
            return "";
        }
    }
}
