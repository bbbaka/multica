package ai.multica.server.storage;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.multica.server.storage.ThumbnailService.Thumbnail;
import ai.multica.server.storage.ThumbnailService.ThumbnailUnavailableException;
import java.awt.Color;
import java.awt.Graphics2D;
import java.awt.Point;
import java.awt.image.BufferedImage;
import java.io.ByteArrayInputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteOrder;
import java.nio.channels.SeekableByteChannel;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.imageio.ImageIO;
import javax.imageio.stream.MemoryCacheImageInputStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ThumbnailServiceTest {
    private Path uploadDir;
    private LocalObjectStorage localStorage;

    @BeforeEach
    void setUp() {
        uploadDir = Path.of("../bin/java/storage-tests-" + UUID.randomUUID())
                .toAbsolutePath()
                .normalize();
        localStorage = new LocalObjectStorage(uploadDir, "");
    }

    @AfterEach
    void tearDown() throws IOException {
        if (uploadDir != null && Files.exists(uploadDir, NOFOLLOW_LINKS)) {
            Files.walkFileTree(uploadDir, new SimpleFileVisitor<>() {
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
    void targetSizeAndEligibilityMatchGoRules() {
        assertThat(ThumbnailService.targetSize(5472, 3072)).isEqualTo(new ImageDimensions.Size(855, 480));
        assertThat(ThumbnailService.targetSize(3072, 5472)).isEqualTo(new ImageDimensions.Size(480, 855));
        assertThat(ThumbnailService.targetSize(4000, 4000)).isEqualTo(new ImageDimensions.Size(480, 480));
        assertThat(ThumbnailService.targetSize(10000, 1000)).isEqualTo(new ImageDimensions.Size(1280, 128));
        assertThat(ThumbnailService.targetSize(1440, 600)).isEqualTo(new ImageDimensions.Size(1152, 480));
        assertThat(ThumbnailService.targetSize(400, 300)).isEqualTo(new ImageDimensions.Size(400, 300));
        assertThat(ThumbnailService.targetSize(1, 1)).isEqualTo(new ImageDimensions.Size(1, 1));

        ThumbnailService svc = new ThumbnailService(localStorage);
        UUID id = UUID.randomUUID();
        assertThat(svc.hasThumbnail("/uploads/workspaces/ws/a.png", "image/png", 600_000, 100, 100))
                .isTrue();
        assertThat(svc.hasThumbnail("/uploads/workspaces/ws/a.jpg", "image/jpeg", 10_000, 2500, 2000))
                .isTrue();
        assertThat(svc.thumbnailUrl(id, "/uploads/workspaces/ws/a.WEBP", "image/webp", 600_000, null, null))
                .isEqualTo("/api/attachments/" + id + "/thumbnail");

        // Small (< 512 KiB and < 4 MP), oversized (> 64 MiB), GIF, or wrong extension -> false.
        assertThat(svc.hasThumbnail("/uploads/workspaces/ws/a.png", "image/png", 10_000, 800, 600))
                .isFalse();
        assertThat(svc.hasThumbnail("/uploads/workspaces/ws/a.png", "image/png", (64L << 20) + 1, 5000, 5000))
                .isFalse();
        assertThat(svc.hasThumbnail("/uploads/workspaces/ws/a.gif", "image/gif", 900_000, 3000, 3000))
                .isFalse();
        assertThat(svc.hasThumbnail("/uploads/workspaces/ws/a.bin", "image/png", 900_000, 3000, 3000))
                .isFalse();
    }

    @Test
    void generateScalesOpaqueToJpegPreservesTranslucentAsPngAndAppliesExifOrientation() throws Exception {
        // 1. Large JPEG -> scaled 855x480 JPEG.
        byte[] largeJpeg = ImageDimensionsTest.encodeImage(
                new BufferedImage(5472, 3072, BufferedImage.TYPE_INT_RGB), "jpeg");
        Thumbnail jpegThumb = ThumbnailService.generate(largeJpeg);
        assertThat(jpegThumb.contentType()).isEqualTo("image/jpeg");
        BufferedImage decodedJpeg = decode(jpegThumb.data());
        assertThat(decodedJpeg.getWidth()).isEqualTo(855);
        assertThat(decodedJpeg.getHeight()).isEqualTo(480);

        // 2. Translucent PNG -> scaled 640x480 PNG preserving alpha.
        BufferedImage translucent = new BufferedImage(1200, 900, BufferedImage.TYPE_INT_ARGB);
        for (int y = 0; y < 900; y++) {
            for (int x = 0; x < 1200; x++) {
                translucent.setRGB(x, y, 0x804080C0);
            }
        }
        Thumbnail pngThumb = ThumbnailService.generate(ImageDimensionsTest.encodeImage(translucent, "png"));
        assertThat(pngThumb.contentType()).isEqualTo("image/png");
        BufferedImage decodedPng = decode(pngThumb.data());
        assertThat(decodedPng.getWidth()).isEqualTo(640);
        assertThat(decodedPng.getHeight()).isEqualTo(480);
        assertThat((decodedPng.getRGB(10, 10) >>> 24) & 0xFF).isBetween(0x70, 0x90);

        // 3. Opaque ARGB PNG (every pixel alpha == 255) -> encoded as image/jpeg.
        BufferedImage opaqueArgb = new BufferedImage(1200, 900, BufferedImage.TYPE_INT_ARGB);
        Graphics2D g = opaqueArgb.createGraphics();
        g.setColor(new Color(40, 120, 200, 255));
        g.fillRect(0, 0, 1200, 900);
        g.dispose();
        Thumbnail opaqueThumb = ThumbnailService.generate(ImageDimensionsTest.encodeImage(opaqueArgb, "png"));
        assertThat(opaqueThumb.contentType()).isEqualTo("image/jpeg");

        // 4. JPEG EXIF orientation 6 (90 deg CW): 1600x1000 left-red / right-blue -> 480x768 top-red / bottom-blue.
        BufferedImage split = new BufferedImage(1600, 1000, BufferedImage.TYPE_INT_RGB);
        Graphics2D sg = split.createGraphics();
        sg.setColor(Color.RED);
        sg.fillRect(0, 0, 800, 1000);
        sg.setColor(Color.BLUE);
        sg.fillRect(800, 0, 800, 1000);
        sg.dispose();

        byte[] rotatedJpeg = ImageDimensionsTest.withJpegOrientation(
                ImageDimensionsTest.encodeImage(split, "jpeg"), 6, ByteOrder.BIG_ENDIAN);
        Thumbnail rotatedThumb = ThumbnailService.generate(rotatedJpeg);
        BufferedImage decodedRotated = decode(rotatedThumb.data());
        assertThat(decodedRotated.getWidth()).isEqualTo(480);
        assertThat(decodedRotated.getHeight()).isEqualTo(768);

        Color topColor = new Color(decodedRotated.getRGB(240, 96));
        Color bottomColor = new Color(decodedRotated.getRGB(240, 672));
        assertThat(topColor.getRed()).isGreaterThan(topColor.getBlue());
        assertThat(bottomColor.getBlue()).isGreaterThan(bottomColor.getRed());
    }

    @Test
    void orientMapsEveryExifOrientationOneThroughEight() {
        int pixelA = 0xFF010000;
        int pixelB = 0xFF020000;
        BufferedImage src = new BufferedImage(2, 1, BufferedImage.TYPE_INT_ARGB);
        src.setRGB(0, 0, pixelA);
        src.setRGB(1, 0, pixelB);

        Map<Integer, Point> expectedAPosition = Map.of(
                1, new Point(0, 0),
                2, new Point(1, 0),
                3, new Point(1, 0),
                4, new Point(0, 0),
                5, new Point(0, 0),
                6, new Point(0, 0),
                7, new Point(0, 1),
                8, new Point(0, 1));

        for (var entry : expectedAPosition.entrySet()) {
            BufferedImage out = ThumbnailService.orient(src, entry.getKey());
            Point p = entry.getValue();
            assertThat(out.getRGB(p.x, p.y))
                    .as("orientation %d", entry.getKey())
                    .isEqualTo(pixelA);
        }
    }

    @Test
    void generateRejectsInvalidGifAndOver40MegapixelSources() throws Exception {
        byte[] gifBytes = ImageDimensionsTest.encodeImage(
                new BufferedImage(20, 20, BufferedImage.TYPE_INT_RGB), "gif");
        byte[] over40MpHeader = ImageDimensionsTest.pngHeaderOnly(10_000, 5_000); // 50 MP > 40 MP

        for (byte[] unsupported : List.of(new byte[0], "corrupt".getBytes(UTF_8), gifBytes, over40MpHeader)) {
            assertThatThrownBy(() -> ThumbnailService.generate(unsupported))
                    .isInstanceOf(ThumbnailUnavailableException.class);
        }
    }

    @Test
    void cachesSidecarAndDistinguishesMissingOriginalFromCorruptOriginal() throws Exception {
        ThumbnailService svc = new ThumbnailService(localStorage);
        BufferedImage translucent = new BufferedImage(1440, 600, BufferedImage.TYPE_INT_ARGB);
        byte[] pngBytes = ImageDimensionsTest.encodeImage(translucent, "png");
        String key = "workspaces/ws-1/large.png";
        localStorage.upload(key, pngBytes, "image/png", "large.png");

        Thumbnail first = svc.getOrCreate(key);
        assertThat(first.contentType()).isEqualTo("image/png");
        BufferedImage rendered = decode(first.data());
        assertThat(rendered.getWidth()).isEqualTo(1152);
        assertThat(rendered.getHeight()).isEqualTo(480);

        // Cached .thumb sidecar exists in storage and serves hits even after original is deleted.
        localStorage.deleteObject(key);
        Thumbnail fromCache = svc.getOrCreate(key);
        assertThat(fromCache.data()).isEqualTo(first.data());

        // Corrupting the .thumb sidecar forces regeneration: missing original throws IOException (HTTP 502).
        localStorage.upload(key + ".thumb", "invalid sidecar".getBytes(UTF_8), "text/plain", "");
        assertThatThrownBy(() -> svc.getOrCreate(key)).isInstanceOf(IOException.class);

        // Corrupt original image throws ThumbnailUnavailableException (HTTP 404).
        localStorage.upload(key, "corrupt image".getBytes(UTF_8), "image/png", "large.png");
        assertThatThrownBy(() -> svc.getOrCreate(key)).isInstanceOf(ThumbnailUnavailableException.class);
    }

    @Test
    void coalescesSingleflightPerKeyAndCapsConcurrentDecodesToTwoSlots() throws Exception {
        byte[] pngBytes = ImageDimensionsTest.encodeImage(
                new BufferedImage(1200, 800, BufferedImage.TYPE_INT_RGB), "png");

        AtomicInteger activeReads = new AtomicInteger();
        AtomicInteger maxActiveReads = new AtomicInteger();
        AtomicInteger singleflightReads = new AtomicInteger();
        CountDownLatch slowGate = new CountDownLatch(1);

        ObjectStorage instrumented = new DelegatingStorage(localStorage) {
            @Override
            public InputStream openStream(String key) throws IOException {
                InputStream raw = super.openStream(key);
                if (key.endsWith(".thumb")) {
                    return raw;
                }
                if (key.contains("shared")) {
                    singleflightReads.incrementAndGet();
                }
                int current = activeReads.incrementAndGet();
                maxActiveReads.accumulateAndGet(current, Math::max);
                return new FilterInputStream(raw) {
                    @Override
                    public void close() throws IOException {
                        try {
                            slowGate.await(2, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        } finally {
                            activeReads.decrementAndGet();
                            super.close();
                        }
                    }
                };
            }
        };

        for (int i = 0; i < 5; i++) {
            instrumented.upload("workspaces/ws/img-" + i + ".png", pngBytes, "image/png", "img.png");
        }
        instrumented.upload("workspaces/ws/shared.png", pngBytes, "image/png", "shared.png");

        ThumbnailService svc = new ThumbnailService(instrumented, 2, Duration.ofSeconds(15));

        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            // 1. Singleflight: 8 concurrent requests for the same key only read & decode once.
            List<Callable<Thumbnail>> sameKeyTasks = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                sameKeyTasks.add(() -> svc.getOrCreate("workspaces/ws/shared.png"));
            }
            Thread.ofVirtual().start(() -> {
                try {
                    Thread.sleep(80);
                } catch (InterruptedException ignored) {
                }
                slowGate.countDown();
            });
            List<Future<Thumbnail>> sameKeyResults = pool.invokeAll(sameKeyTasks);
            for (Future<Thumbnail> f : sameKeyResults) {
                assertThat(f.get().contentType()).isEqualTo("image/jpeg");
            }
            assertThat(singleflightReads.get()).isEqualTo(1);
        }

        // 2. Semaphore: 5 distinct uncached keys must never exceed 2 active concurrent decodes.
        CountDownLatch slotGate = new CountDownLatch(1);
        CountDownLatch twoEntered = new CountDownLatch(2);
        AtomicInteger concurrent = new AtomicInteger();
        AtomicInteger peakConcurrent = new AtomicInteger();

        ObjectStorage slotInstrumented = new DelegatingStorage(localStorage) {
            @Override
            public InputStream openStream(String key) throws IOException {
                InputStream raw = super.openStream(key);
                if (key.endsWith(".thumb")) {
                    return raw;
                }
                int cur = concurrent.incrementAndGet();
                peakConcurrent.accumulateAndGet(cur, Math::max);
                twoEntered.countDown();
                try {
                    slotGate.await(2, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    concurrent.decrementAndGet();
                }
                return raw;
            }
        };
        ThumbnailService boundedSvc = new ThumbnailService(slotInstrumented, 2, Duration.ofSeconds(15));

        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<Thumbnail>> futures = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                String k = "workspaces/ws/img-" + i + ".png";
                futures.add(pool.submit(() -> boundedSvc.getOrCreate(k)));
            }
            assertThat(twoEntered.await(5, TimeUnit.SECONDS)).isTrue();
            Thread.sleep(60);
            assertThat(peakConcurrent.get()).isEqualTo(2);
            slotGate.countDown();
            for (Future<Thumbnail> f : futures) {
                assertThat(f.get().contentType()).isEqualTo("image/jpeg");
            }
            assertThat(peakConcurrent.get()).isLessThanOrEqualTo(2);
        }
    }

    private static BufferedImage decode(byte[] bytes) throws IOException {
        var iis = new MemoryCacheImageInputStream(new ByteArrayInputStream(bytes));
        BufferedImage img = ImageIO.read(iis);
        assertThat(img).isNotNull();
        return img;
    }

    private abstract static class DelegatingStorage implements ObjectStorage {
        private final ObjectStorage delegate;

        DelegatingStorage(ObjectStorage delegate) {
            this.delegate = delegate;
        }

        @Override
        public boolean isLocal() {
            return delegate.isLocal();
        }

        @Override
        public String cdnDomain() {
            return delegate.cdnDomain();
        }

        @Override
        public String objectUrl(String key) {
            return delegate.objectUrl(key);
        }

        @Override
        public String keyFromUrl(String rawUrl) {
            return delegate.keyFromUrl(rawUrl);
        }

        @Override
        public String upload(String key, byte[] data, String contentType, String filename) throws IOException {
            return delegate.upload(key, data, contentType, filename);
        }

        @Override
        public SeekableByteChannel openSeekable(String key) throws IOException {
            return delegate.openSeekable(key);
        }

        @Override
        public InputStream openStream(String key) throws IOException {
            return delegate.openStream(key);
        }

        @Override
        public void deleteObject(String key) throws IOException {
            delegate.deleteObject(key);
        }

        @Override
        public void deleteObjects(List<String> keys) throws IOException {
            delegate.deleteObjects(keys);
        }

        @Override
        public List<String> listKeys(String prefix) throws IOException {
            return delegate.listKeys(prefix);
        }

        @Override
        public void deletePrefix(String prefix) throws IOException {
            delegate.deletePrefix(prefix);
        }

        @Override
        public boolean supportsPresign() {
            return delegate.supportsPresign();
        }

        @Override
        public String presignGet(String key, Duration ttl, String responseContentDisposition) throws IOException {
            return delegate.presignGet(key, ttl, responseContentDisposition);
        }
    }
}
