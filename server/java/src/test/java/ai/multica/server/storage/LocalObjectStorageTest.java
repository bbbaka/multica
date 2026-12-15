package ai.multica.server.storage;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.SeekableByteChannel;
import java.nio.file.DirectoryStream;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.SecureDirectoryStream;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.BasicFileAttributeView;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.FileAttributeView;
import java.nio.file.attribute.FileTime;
import java.nio.file.attribute.PosixFilePermission;
import java.time.Duration;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;

class LocalObjectStorageTest {
    private Path sandboxRoot;
    private Path uploadDir;
    private Path outsideDir;

    @BeforeEach
    void setUp() throws IOException {
        sandboxRoot = Path.of("../bin/java/storage-tests-" + UUID.randomUUID())
                .toAbsolutePath()
                .normalize();
        uploadDir = sandboxRoot.resolve("uploads");
        outsideDir = sandboxRoot.resolve("outside");
        Files.createDirectories(uploadDir);
        Files.createDirectories(outsideDir);
    }

    @AfterEach
    void tearDown() throws IOException {
        if (sandboxRoot != null && Files.exists(sandboxRoot, NOFOLLOW_LINKS)) {
            Files.walkFileTree(sandboxRoot, new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                    Files.deleteIfExists(file);
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult postVisitDirectory(Path dir, IOException exc) throws IOException {
                    Files.deleteIfExists(dir);
                    return FileVisitResult.CONTINUE;
                }
            });
        }
    }

    @Test
    void uploadOpenUrlAndMetadataSidecarRoundTrip() throws Exception {
        var env = new MockEnvironment()
                .withProperty("LOCAL_UPLOAD_DIR", uploadDir.toString())
                .withProperty("LOCAL_UPLOAD_BASE_URL", "https://api.example.test:8443/");
        LocalObjectStorage store = LocalObjectStorage.fromEnvironment(env);

        assertThat(store.isLocal()).isTrue();
        assertThat(store.supportsPresign()).isFalse();
        assertThat(store.cdnDomain()).isEqualTo("api.example.test");
        assertThatThrownBy(() -> store.presignGet("a.txt", Duration.ofMinutes(5), ""))
                .isInstanceOf(UnsupportedOperationException.class);

        byte[] payload = "0123456789".getBytes(UTF_8);
        String key = "workspaces/ws-1/notes.txt";
        String url = store.upload(key, payload, "text/plain; charset=utf-8", "report<1>&2.txt");

        assertThat(url).isEqualTo("https://api.example.test:8443/uploads/" + key);
        assertThat(store.objectUrl(key)).isEqualTo(url);
        assertThat(store.keyFromUrl(url)).isEqualTo(key);
        assertThat(store.keyFromUrl("/uploads/" + key)).isEqualTo(key);
        assertThat(store.keyFromUrl("just-a-file.png")).isEqualTo("just-a-file.png");
        assertThat(store.keyFromUrl("")).isEmpty();

        // Verify 0644 permissions and sidecar JSON with Go HTML-safe escaping.
        Path storedFile = uploadDir.resolve(key);
        Set<PosixFilePermission> perms = Files.getPosixFilePermissions(storedFile, NOFOLLOW_LINKS);
        assertThat(perms).contains(PosixFilePermission.OTHERS_READ);

        Path sidecar = uploadDir.resolve(key + ".meta.json");
        assertThat(Files.readString(sidecar, UTF_8))
                .isEqualTo("{\"filename\":\"report\\u003c1\\u003e\\u00262.txt\",\"content_type\":\"text/plain; charset=utf-8\"}");

        // Verify seekable channel random access.
        try (SeekableByteChannel ch = store.openSeekable(key)) {
            assertThat(ch.size()).isEqualTo(10);
            ch.position(4);
            ByteBuffer slice = ByteBuffer.allocate(3);
            assertThat(ch.read(slice)).isEqualTo(3);
            assertThat(new String(slice.array(), UTF_8)).isEqualTo("456");
        }

        // Verify InputStream read.
        try (InputStream in = store.openStream(key)) {
            assertThat(in.readAllBytes()).isEqualTo(payload);
        }

        // Empty filename skips .meta.json sidecar.
        store.upload("no-meta.bin", new byte[] {1, 2}, "application/octet-stream", "");
        assertThat(Files.exists(uploadDir.resolve("no-meta.bin.meta.json"), NOFOLLOW_LINKS))
                .isFalse();
    }

    @Test
    void atomicOverwriteAndDeleteReclaimSidecarAndCrashLeftoverTempFile() throws Exception {
        LocalObjectStorage store = new LocalObjectStorage(uploadDir, "");
        assertThat(store.objectUrl("a.txt")).isEqualTo("/uploads/a.txt");
        assertThat(store.cdnDomain()).isEmpty();

        String key = "workspaces/ws-1/doc.txt";
        store.upload(key, "first".getBytes(UTF_8), "text/plain", "doc.txt");
        store.upload(key, "second".getBytes(UTF_8), "text/plain", "doc.txt");
        try (InputStream in = store.openStream(key)) {
            assertThat(new String(in.readAllBytes(), UTF_8)).isEqualTo("second");
        }

        // Plant a crash-leftover .<basename>.tmp file alongside the object and its .meta.json sidecar.
        Path dir = uploadDir.resolve("workspaces/ws-1");
        Path crashTemp = dir.resolve(".doc.txt.tmp");
        Files.writeString(crashTemp, "partial", UTF_8);

        store.deleteObject(key);
        assertThat(Files.exists(dir.resolve("doc.txt"), NOFOLLOW_LINKS)).isFalse();
        assertThat(Files.exists(dir.resolve("doc.txt.meta.json"), NOFOLLOW_LINKS)).isFalse();
        assertThat(Files.exists(crashTemp, NOFOLLOW_LINKS)).isFalse();

        // Deleting an already-deleted or missing key is idempotent.
        store.deleteObject(key);
        store.deleteObject("workspaces/nonexistent/missing.txt");
    }

    @Test
    void rejectsTraversalInternalSidecarsAndSymlinksAcrossOpenWriteAndDelete() throws Exception {
        LocalObjectStorage store = new LocalObjectStorage(uploadDir, "");
        store.upload("workspaces/ws/real.txt", "secret".getBytes(UTF_8), "text/plain", "real.txt");

        // User-uploaded ".tmp" extension (non-dot-prefixed key) is allowed, while dot-prefixed staging files are blocked.
        store.upload("workspaces/ws/0198-user.tmp", "ok".getBytes(UTF_8), "application/octet-stream", "notes.tmp");
        try (InputStream in = store.openStream("workspaces/ws/0198-user.tmp")) {
            assertThat(new String(in.readAllBytes(), UTF_8)).isEqualTo("ok");
        }

        Path outsideSecret = outsideDir.resolve("outside.txt");
        Files.writeString(outsideSecret, "keep-me", UTF_8);

        Files.createSymbolicLink(uploadDir.resolve("workspaces/ws/file-link"), outsideSecret);
        Files.createSymbolicLink(uploadDir.resolve("workspaces/dir-link"), outsideDir);
        Files.writeString(uploadDir.resolve("workspaces/ws/.real.txt.tmp"), "staging", UTF_8);

        List<String> invalidKeys = List.of(
                "",
                ".",
                "..",
                "../outside/outside.txt",
                "workspaces/../../outside/outside.txt",
                "/etc/passwd",
                "workspaces\\ws\\real.txt",
                "workspaces/ws/real.txt.meta.json",
                "workspaces/ws/.real.txt.tmp",
                "workspaces/ws/file-link",
                "workspaces/dir-link/outside.txt");

        for (String bad : invalidKeys) {
            assertThatThrownBy(() -> store.openSeekable(bad))
                    .as("openSeekable(%s)", bad)
                    .isInstanceOf(IOException.class);
            assertThatThrownBy(() -> store.openStream(bad))
                    .as("openStream(%s)", bad)
                    .isInstanceOf(IOException.class);
            assertThatThrownBy(() -> store.upload(bad, new byte[] {1}, "text/plain", "x.txt"))
                    .as("upload(%s)", bad)
                    .isInstanceOf(IOException.class);
        }

        // deleteObject must also refuse symlinks and traversal without touching outsideSecret.
        for (String badDelete : List.of(
                "../outside/outside.txt",
                "workspaces/ws/file-link",
                "workspaces/dir-link/outside.txt",
                "workspaces/ws/real.txt.meta.json")) {
            assertThatThrownBy(() -> store.deleteObject(badDelete))
                    .as("deleteObject(%s)", badDelete)
                    .isInstanceOf(IOException.class);
        }
        assertThat(Files.readString(outsideSecret, UTF_8)).isEqualTo("keep-me");
    }

    @Test
    void listKeysDeleteObjectsAndDeletePrefixIsolateWorkspacesAndPruneEmptyDirs() throws Exception {
        LocalObjectStorage store = new LocalObjectStorage(uploadDir, "");
        String target = "11111111-1111-1111-1111-111111111111";
        String sibling = "11111111-1111-1111-1111-1111111111112";

        List<String> targetKeys = List.of(
                "workspaces/" + target + "/a.png",
                "workspaces/" + target + "/a.png.thumb",
                "workspaces/" + target + "/nested/b.txt");
        List<String> keepKeys = List.of(
                "workspaces/" + sibling + "/d.png",
                "users/u1/avatar.png");

        for (String k : targetKeys) {
            store.upload(k, "data".getBytes(UTF_8), "image/png", "f.png");
        }
        for (String k : keepKeys) {
            store.upload(k, "keep".getBytes(UTF_8), "image/png", "k.png");
        }
        // Also plant an orphan staging file inside target workspace to ensure deletePrefix removes everything.
        Files.writeString(uploadDir.resolve("workspaces/" + target + "/.orphan.tmp"), "partial", UTF_8);

        // listKeys returns logical keys without internal .meta.json or .*.tmp files.
        assertThat(store.listKeys(ObjectStorage.workspacePrefix(target)))
                .containsExactlyElementsOf(targetKeys.stream().sorted().toList());

        for (String badPrefix : List.of("", "/", "workspaces/" + target)) {
            assertThatThrownBy(() -> store.deletePrefix(badPrefix)).isInstanceOf(IllegalArgumentException.class);
        }

        store.deletePrefix(ObjectStorage.workspacePrefix(target));

        assertThat(store.listKeys(ObjectStorage.workspacePrefix(target))).isEmpty();
        assertThat(Files.exists(uploadDir.resolve("workspaces/" + target), NOFOLLOW_LINKS))
                .isFalse();
        assertThat(store.listKeys("")).containsExactlyInAnyOrderElementsOf(keepKeys);

        // deleteObjects also prunes emptied parent directories up to uploadDir without removing uploadDir itself.
        store.deleteObjects(keepKeys);
        assertThat(store.listKeys("")).isEmpty();
        assertThat(Files.isDirectory(uploadDir, NOFOLLOW_LINKS)).isTrue();
        assertThat(Files.exists(uploadDir.resolve("workspaces"), NOFOLLOW_LINKS)).isFalse();
        assertThat(Files.exists(uploadDir.resolve("users"), NOFOLLOW_LINKS)).isFalse();
    }

    @Test
    void secureDirectoryStreamBranchHandlesLifecycleAndDefendsSymlinks() throws Exception {
        LocalObjectStorage store = new LocalObjectStorage(uploadDir, "", TestSecureDirectoryStream::new);
        String key = "workspaces/ws-sec/item.txt";
        store.upload(key, "secure-payload".getBytes(UTF_8), "text/plain", "item.txt");

        try (SeekableByteChannel ch = store.openSeekable(key)) {
            ByteBuffer buf = ByteBuffer.allocate((int) ch.size());
            ch.read(buf);
            assertThat(new String(buf.array(), UTF_8)).isEqualTo("secure-payload");
        }
        assertThat(store.listKeys("workspaces/ws-sec/")).containsExactly(key);

        Path outsideFile = outsideDir.resolve("sec-outside.txt");
        Files.writeString(outsideFile, "untouched", UTF_8);
        Files.createSymbolicLink(uploadDir.resolve("workspaces/ws-sec/sym"), outsideFile);

        assertThatThrownBy(() -> store.openSeekable("workspaces/ws-sec/sym")).isInstanceOf(IOException.class);
        assertThatThrownBy(() -> store.upload("workspaces/ws-sec/sym", new byte[] {1}, "text/plain", "s.txt"))
                .isInstanceOf(IOException.class);
        assertThatThrownBy(() -> store.deleteObject("workspaces/ws-sec/sym")).isInstanceOf(IOException.class);
        assertThat(Files.readString(outsideFile, UTF_8)).isEqualTo("untouched");

        Files.delete(uploadDir.resolve("workspaces/ws-sec/sym"));
        store.deletePrefix("workspaces/ws-sec/");
        assertThat(store.listKeys("workspaces/ws-sec/")).isEmpty();
    }

    private static final class TestSecureDirectoryStream implements SecureDirectoryStream<Path> {
        private final Path base;
        private final DirectoryStream<Path> delegate;

        TestSecureDirectoryStream(Path base) throws IOException {
            this.base = base;
            this.delegate = Files.newDirectoryStream(base);
        }

        @Override
        public SecureDirectoryStream<Path> newDirectoryStream(Path path, LinkOption... options) throws IOException {
            Path target = base.resolve(path);
            BasicFileAttributes attrs = Files.readAttributes(target, BasicFileAttributes.class, options);
            if (!attrs.isDirectory()) {
                throw new IOException("not a directory: " + target);
            }
            return new TestSecureDirectoryStream(target);
        }

        @Override
        public SeekableByteChannel newByteChannel(
                Path path, Set<? extends OpenOption> options, FileAttribute<?>... attrs) throws IOException {
            return Files.newByteChannel(base.resolve(path), options, attrs);
        }

        @Override
        public void deleteFile(Path path) throws IOException {
            Files.delete(base.resolve(path));
        }

        @Override
        public void deleteDirectory(Path path) throws IOException {
            BasicFileAttributes attrs = Files.readAttributes(base.resolve(path), BasicFileAttributes.class, NOFOLLOW_LINKS);
            if (!attrs.isDirectory()) {
                throw new IOException("not a directory");
            }
            Files.delete(base.resolve(path));
        }

        @Override
        public void move(Path srcpath, SecureDirectoryStream<Path> targetdir, Path targetpath) throws IOException {
            Path dstBase = ((TestSecureDirectoryStream) targetdir).base;
            Files.move(base.resolve(srcpath), dstBase.resolve(targetpath), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        }

        @Override
        @SuppressWarnings("unchecked")
        public <V extends FileAttributeView> V getFileAttributeView(Class<V> type) {
            if (type == BasicFileAttributeView.class) {
                return (V) viewFor(base, NOFOLLOW_LINKS);
            }
            return null;
        }

        @Override
        @SuppressWarnings("unchecked")
        public <V extends FileAttributeView> V getFileAttributeView(Path path, Class<V> type, LinkOption... options) {
            if (type == BasicFileAttributeView.class) {
                return (V) viewFor(base.resolve(path), options);
            }
            return null;
        }

        private static BasicFileAttributeView viewFor(Path target, LinkOption... options) {
            return new BasicFileAttributeView() {
                @Override
                public String name() {
                    return "basic";
                }

                @Override
                public BasicFileAttributes readAttributes() throws IOException {
                    return Files.readAttributes(target, BasicFileAttributes.class, options);
                }

                @Override
                public void setTimes(FileTime lastModifiedTime, FileTime lastAccessTime, FileTime createTime) {}
            };
        }

        @Override
        public Iterator<Path> iterator() {
            return delegate.iterator();
        }

        @Override
        public void close() throws IOException {
            delegate.close();
        }
    }
}
