package ai.multica.server.storage;

import java.awt.AlphaComposite;
import java.awt.Graphics2D;
import java.awt.RenderingHints;
import java.awt.image.BufferedImage;
import java.awt.image.DataBufferInt;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.util.Iterator;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import javax.imageio.IIOImage;
import javax.imageio.ImageIO;
import javax.imageio.ImageReader;
import javax.imageio.ImageWriteParam;
import javax.imageio.ImageWriter;
import javax.imageio.stream.MemoryCacheImageInputStream;
import javax.imageio.stream.MemoryCacheImageOutputStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * Bounded, singleflight image thumbnail renderer and {@code <key>.thumb} storage cache.
 */
@Component
public class ThumbnailService {
    private static final Logger LOG = LoggerFactory.getLogger(ThumbnailService.class);

    public static final int SHORT_SIDE = 480;
    public static final int MAX_LONG_SIDE = 1280;
    public static final long MIN_SOURCE_BYTES = 512L << 10;
    public static final long MIN_SOURCE_PIXELS = 4_000_000L;
    public static final long MAX_SOURCE_BYTES = 64L << 20;
    public static final long MAX_STORED_BYTES = 8L << 20;
    public static final long MAX_SOURCE_PIXELS = 40_000_000L;
    public static final float JPEG_QUALITY = 0.82f;
    public static final String CACHE_CONTROL = "private, max-age=1800";

    private static final int DEFAULT_CONCURRENCY_SLOTS = 2;
    private static final Duration DEFAULT_GENERATION_TIMEOUT = Duration.ofMinutes(2);
    private static final Set<String> SUPPORTED_CONTENT_TYPES = Set.of("image/jpeg", "image/png", "image/webp");
    private static final Set<String> SUPPORTED_EXTENSIONS = Set.of(".jpg", ".jpeg", ".png", ".webp");

    private final ObjectStorage storage;
    private final Semaphore slots;
    private final Duration generationTimeout;
    private final ConcurrentHashMap<String, CompletableFuture<Thumbnail>> inFlight = new ConcurrentHashMap<>();

    @Autowired
    public ThumbnailService(ObjectStorage storage) {
        this(storage, DEFAULT_CONCURRENCY_SLOTS, DEFAULT_GENERATION_TIMEOUT);
    }

    ThumbnailService(ObjectStorage storage, int maxConcurrentGenerations, Duration generationTimeout) {
        this.storage = Objects.requireNonNull(storage, "storage");
        if (maxConcurrentGenerations <= 0) {
            throw new IllegalArgumentException("maxConcurrentGenerations must be positive");
        }
        this.slots = new Semaphore(maxConcurrentGenerations);
        this.generationTimeout = Objects.requireNonNull(generationTimeout, "generationTimeout");
    }

    /**
     * Rendered thumbnail bytes and MIME type ({@code image/jpeg} or {@code image/png}).
     */
    public record Thumbnail(byte[] data, String contentType) {}

    /**
     * Signals that an image is ineligible for thumbnailing (unsupported format, corrupt image,
     * oversized dimensions {@code > 40 MP}, or oversized payload {@code > 64 MiB}), which HTTP
     * routes map to {@code 404 {"error":"thumbnail not available"}}.
     */
    public static final class ThumbnailUnavailableException extends RuntimeException {
        public ThumbnailUnavailableException(String message) {
            super(message);
        }

        public ThumbnailUnavailableException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    public static boolean isSupportedContentType(String contentType) {
        return contentType != null && SUPPORTED_CONTENT_TYPES.contains(contentType);
    }

    public static Optional<String> thumbnailKey(String objectKey) {
        String ext = MimeSniffer.posixExt(objectKey).toLowerCase(Locale.ROOT);
        if (SUPPORTED_EXTENSIONS.contains(ext)) {
            return Optional.of(objectKey + ".thumb");
        }
        return Optional.empty();
    }

    public boolean hasThumbnail(String rawUrl, String contentType, long sizeBytes, Integer width, Integer height) {
        if (!isSupportedContentType(contentType) || sizeBytes > MAX_SOURCE_BYTES) {
            return false;
        }
        if (thumbnailKey(storage.keyFromUrl(rawUrl)).isEmpty()) {
            return false;
        }
        return sizeBytes >= MIN_SOURCE_BYTES
                || (width != null && height != null && (long) width * (long) height >= MIN_SOURCE_PIXELS);
    }

    public String thumbnailUrl(
            UUID attachmentId, String rawUrl, String contentType, long sizeBytes, Integer width, Integer height) {
        if (attachmentId == null || !hasThumbnail(rawUrl, contentType, sizeBytes, width, height)) {
            return null;
        }
        return "/api/attachments/" + attachmentId + "/thumbnail";
    }

    /**
     * Computes target thumbnail dimensions keeping aspect ratio: short side shrinks to {@code 480}
     * and long side to at most {@code 1280}; smaller images retain their dimensions.
     */
    public static ImageDimensions.Size targetSize(int width, int height) {
        int shortSide = Math.min(width, height);
        int longSide = Math.max(width, height);
        double scale = Math.min(1.0, Math.min((double) SHORT_SIDE / shortSide, (double) MAX_LONG_SIDE / longSide));
        int outW = Math.max(1, (int) Math.round(width * scale));
        int outH = Math.max(1, (int) Math.round(height * scale));
        return new ImageDimensions.Size(outW, outH);
    }

    /**
     * Loads a cached {@code <objectKey>.thumb} sidecar from {@link ObjectStorage} or renders and caches one,
     * coalescing concurrent callers for the same {@code thumbKey} and bounding active decodes to 2 slots.
     */
    public Thumbnail getOrCreate(String objectKey) throws IOException {
        String thumbKey = thumbnailKey(objectKey)
                .orElseThrow(() -> new ThumbnailUnavailableException("thumbnail not available for key: " + objectKey));

        Optional<Thumbnail> cached = readStoredThumbnail(thumbKey);
        if (cached.isPresent()) {
            return cached.get();
        }

        CompletableFuture<Thumbnail> created = new CompletableFuture<>();
        CompletableFuture<Thumbnail> active = inFlight.putIfAbsent(thumbKey, created);
        if (active == null) {
            active = created;
            Thread.ofVirtual().name("thumbnail-gen").start(() -> {
                try {
                    Thumbnail rendered = generateAndStore(objectKey, thumbKey);
                    inFlight.remove(thumbKey, created);
                    created.complete(rendered);
                } catch (Throwable t) {
                    inFlight.remove(thumbKey, created);
                    created.completeExceptionally(t);
                }
            });
        }

        try {
            return active.get(generationTimeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("thumbnail generation interrupted", e);
        } catch (TimeoutException e) {
            throw new IOException("thumbnail generation timed out", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof ThumbnailUnavailableException unavailable) {
                throw unavailable;
            }
            if (cause instanceof IOException io) {
                throw io;
            }
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new IOException("failed to build thumbnail", cause);
        }
    }

    /**
     * Alias for {@link #getOrCreate(String)}.
     */
    public Thumbnail loadThumbnail(String objectKey) throws IOException {
        return getOrCreate(objectKey);
    }

    /**
     * Asynchronously prewarms the thumbnail cache for {@code objectKey} on a virtual thread.
     */
    public void prewarm(String objectKey) {
        if (thumbnailKey(objectKey).isEmpty()) {
            return;
        }
        Thread.ofVirtual().name("thumbnail-prewarm").start(() -> {
            try {
                getOrCreate(objectKey);
            } catch (ThumbnailUnavailableException ignored) {
                // Unsupported or corrupt sources are silently left uncached.
            } catch (Exception e) {
                LOG.warn("Failed to prewarm attachment thumbnail for key {}", objectKey, e);
            }
        });
    }

    /**
     * Pure in-memory thumbnail renderer: validates header and {@code <= 40 MP} pixel budget,
     * decodes image, scales bicubically, applies JPEG EXIF orientation {@code 1..8}, and encodes
     * opaque results as JPEG ({@code q=0.82f}) and translucent results as PNG.
     */
    public static Thumbnail generate(byte[] data) {
        if (data == null || data.length == 0 || data.length > MAX_SOURCE_BYTES) {
            throw new ThumbnailUnavailableException("thumbnail: unsupported source byte length");
        }
        ImageDimensions.Header header = ImageDimensions.parseHeader(data)
                .orElseThrow(() -> new ThumbnailUnavailableException("thumbnail: unsupported or malformed header"));
        switch (header.format()) {
            case "jpeg", "png", "webp" -> {}
            default -> throw new ThumbnailUnavailableException("thumbnail: unsupported format " + header.format());
        }
        if (header.rawWidth() <= 0
                || header.rawHeight() <= 0
                || (long) header.rawWidth() * (long) header.rawHeight() > MAX_SOURCE_PIXELS) {
            throw new ThumbnailUnavailableException(
                    "thumbnail: dimensions out of bounds " + header.rawWidth() + "x" + header.rawHeight());
        }

        BufferedImage src = decodeInMemory(data);
        int orientation = "jpeg".equals(header.format()) ? header.orientation() : 1;

        int srcW = src.getWidth();
        int srcH = src.getHeight();
        boolean transposed = orientation >= 5;
        int displayW = transposed ? srcH : srcW;
        int displayH = transposed ? srcW : srcH;

        ImageDimensions.Size outSize = targetSize(displayW, displayH);
        int scaledW = transposed ? outSize.height() : outSize.width();
        int scaledH = transposed ? outSize.width() : outSize.height();

        BufferedImage scaled = scaleBicubic(src, scaledW, scaledH);
        BufferedImage oriented = orient(scaled, orientation);

        if (isOpaque(oriented)) {
            BufferedImage rgb = toRgb(oriented);
            return new Thumbnail(encodeJpeg(rgb, JPEG_QUALITY), "image/jpeg");
        }
        return new Thumbnail(encodePng(oriented), "image/png");
    }

    private Thumbnail generateAndStore(String objectKey, String thumbKey) throws IOException {
        boolean acquired;
        try {
            acquired = slots.tryAcquire(generationTimeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted waiting for thumbnail slot", e);
        }
        if (!acquired) {
            throw new IOException("timed out waiting for thumbnail slot");
        }
        try {
            Optional<Thumbnail> cached = readStoredThumbnail(thumbKey);
            if (cached.isPresent()) {
                return cached.get();
            }

            byte[] original;
            try (InputStream stream = storage.openStream(objectKey)) {
                original = stream.readNBytes((int) MAX_SOURCE_BYTES + 1);
            }
            if (original.length > MAX_SOURCE_BYTES) {
                throw new ThumbnailUnavailableException("source object exceeds 64 MiB limit");
            }

            Thumbnail thumb = generate(original);
            String filename = "image/png".equals(thumb.contentType()) ? "thumbnail.png" : "thumbnail.jpg";
            try {
                storage.upload(thumbKey, thumb.data(), thumb.contentType(), filename);
            } catch (IOException e) {
                LOG.warn("Failed to store attachment thumbnail for key {}", thumbKey, e);
            }
            return thumb;
        } finally {
            slots.release();
        }
    }

    private Optional<Thumbnail> readStoredThumbnail(String thumbKey) {
        try (InputStream stream = storage.openStream(thumbKey)) {
            byte[] data = stream.readNBytes((int) MAX_STORED_BYTES + 1);
            if (data.length == 0 || data.length > MAX_STORED_BYTES) {
                return Optional.empty();
            }
            String contentType = MimeSniffer.detectContentType(data);
            if ("image/jpeg".equals(contentType) || "image/png".equals(contentType)) {
                return Optional.of(new Thumbnail(data, contentType));
            }
            return Optional.empty();
        } catch (IOException e) {
            return Optional.empty();
        }
    }

    private static BufferedImage decodeInMemory(byte[] data) {
        try (var bais = new ByteArrayInputStream(data);
                var iis = new MemoryCacheImageInputStream(bais)) {
            Iterator<ImageReader> readers = ImageIO.getImageReaders(iis);
            if (!readers.hasNext()) {
                throw new ThumbnailUnavailableException("thumbnail: no ImageIO decoder available");
            }
            ImageReader reader = readers.next();
            try {
                reader.setInput(iis, true, true);
                BufferedImage decoded = reader.read(0);
                if (decoded == null || decoded.getWidth() <= 0 || decoded.getHeight() <= 0) {
                    throw new ThumbnailUnavailableException("thumbnail: failed to decode image");
                }
                return decoded;
            } finally {
                reader.dispose();
            }
        } catch (ThumbnailUnavailableException e) {
            throw e;
        } catch (IOException | RuntimeException e) {
            throw new ThumbnailUnavailableException("thumbnail: corrupt or unsupported image data", e);
        }
    }

    private static BufferedImage scaleBicubic(BufferedImage src, int targetW, int targetH) {
        boolean hasAlpha = src.getColorModel().hasAlpha();
        // Interpolate in premultiplied alpha space so transparent pixels do not bleed dark halos.
        int bufferType = hasAlpha ? BufferedImage.TYPE_INT_ARGB_PRE : BufferedImage.TYPE_INT_RGB;
        BufferedImage scaled = new BufferedImage(targetW, targetH, bufferType);
        Graphics2D g = scaled.createGraphics();
        try {
            g.setComposite(AlphaComposite.Src);
            g.setRenderingHint(RenderingHints.KEY_INTERPOLATION, RenderingHints.VALUE_INTERPOLATION_BICUBIC);
            g.setRenderingHint(RenderingHints.KEY_RENDERING, RenderingHints.VALUE_RENDER_QUALITY);
            g.drawImage(src, 0, 0, targetW, targetH, null);
        } finally {
            g.dispose();
        }
        if (hasAlpha) {
            scaled.coerceData(false);
        }
        return scaled;
    }

    static BufferedImage orient(BufferedImage src, int orientation) {
        if (orientation < 2 || orientation > 8) {
            return src;
        }
        int w = src.getWidth();
        int h = src.getHeight();
        int dstW = orientation >= 5 ? h : w;
        int dstH = orientation >= 5 ? w : h;
        int dstType = src.getColorModel().hasAlpha() ? BufferedImage.TYPE_INT_ARGB : BufferedImage.TYPE_INT_RGB;
        BufferedImage dst = new BufferedImage(dstW, dstH, dstType);
        for (int y = 0; y < dstH; y++) {
            for (int x = 0; x < dstW; x++) {
                int sx;
                int sy;
                switch (orientation) {
                    case 2 -> {
                        sx = w - 1 - x;
                        sy = y;
                    }
                    case 3 -> {
                        sx = w - 1 - x;
                        sy = h - 1 - y;
                    }
                    case 4 -> {
                        sx = x;
                        sy = h - 1 - y;
                    }
                    case 5 -> {
                        sx = y;
                        sy = x;
                    }
                    case 6 -> {
                        sx = y;
                        sy = h - 1 - x;
                    }
                    case 7 -> {
                        sx = w - 1 - y;
                        sy = h - 1 - x;
                    }
                    case 8 -> {
                        sx = w - 1 - y;
                        sy = x;
                    }
                    default -> {
                        sx = x;
                        sy = y;
                    }
                }
                dst.setRGB(x, y, src.getRGB(sx, sy));
            }
        }
        return dst;
    }

    static boolean isOpaque(BufferedImage img) {
        if (!img.getColorModel().hasAlpha()) {
            return true;
        }
        int w = img.getWidth();
        int h = img.getHeight();
        if (img.getRaster().getDataBuffer() instanceof DataBufferInt intBuf
                && (img.getType() == BufferedImage.TYPE_INT_ARGB
                        || img.getType() == BufferedImage.TYPE_INT_ARGB_PRE)) {
            int[] pixels = intBuf.getData();
            int limit = w * h;
            for (int i = 0; i < limit; i++) {
                if ((pixels[i] >>> 24) != 0xFF) {
                    return false;
                }
            }
            return true;
        }
        for (int y = 0; y < h; y++) {
            for (int x = 0; x < w; x++) {
                if ((img.getRGB(x, y) >>> 24) != 0xFF) {
                    return false;
                }
            }
        }
        return true;
    }

    private static BufferedImage toRgb(BufferedImage src) {
        if (src.getType() == BufferedImage.TYPE_INT_RGB) {
            return src;
        }
        int w = src.getWidth();
        int h = src.getHeight();
        BufferedImage rgb = new BufferedImage(w, h, BufferedImage.TYPE_INT_RGB);
        int[] dstPixels = ((DataBufferInt) rgb.getRaster().getDataBuffer()).getData();
        if (src.getRaster().getDataBuffer() instanceof DataBufferInt srcBuf
                && (src.getType() == BufferedImage.TYPE_INT_ARGB
                        || src.getType() == BufferedImage.TYPE_INT_ARGB_PRE)) {
            int[] srcPixels = srcBuf.getData();
            int limit = w * h;
            for (int i = 0; i < limit; i++) {
                dstPixels[i] = srcPixels[i] & 0x00FFFFFF;
            }
            return rgb;
        }
        int idx = 0;
        for (int y = 0; y < h; y++) {
            for (int x = 0; x < w; x++) {
                dstPixels[idx++] = src.getRGB(x, y) & 0x00FFFFFF;
            }
        }
        return rgb;
    }

    private static byte[] encodeJpeg(BufferedImage rgb, float quality) {
        Iterator<ImageWriter> writers = ImageIO.getImageWritersByFormatName("jpeg");
        if (!writers.hasNext()) {
            throw new IllegalStateException("JPEG ImageWriter unavailable");
        }
        ImageWriter writer = writers.next();
        try (var baos = new ByteArrayOutputStream();
                var ios = new MemoryCacheImageOutputStream(baos)) {
            writer.setOutput(ios);
            ImageWriteParam param = writer.getDefaultWriteParam();
            param.setCompressionMode(ImageWriteParam.MODE_EXPLICIT);
            param.setCompressionQuality(quality);
            writer.write(null, new IIOImage(rgb, null, null), param);
            ios.flush();
            return baos.toByteArray();
        } catch (IOException e) {
            throw new IllegalStateException("thumbnail: failed to encode JPEG", e);
        } finally {
            writer.dispose();
        }
    }

    private static byte[] encodePng(BufferedImage img) {
        Iterator<ImageWriter> writers = ImageIO.getImageWritersByFormatName("png");
        if (!writers.hasNext()) {
            throw new IllegalStateException("PNG ImageWriter unavailable");
        }
        ImageWriter writer = writers.next();
        try (var baos = new ByteArrayOutputStream();
                var ios = new MemoryCacheImageOutputStream(baos)) {
            writer.setOutput(ios);
            writer.write(null, new IIOImage(img, null, null), null);
            ios.flush();
            return baos.toByteArray();
        } catch (IOException e) {
            throw new IllegalStateException("thumbnail: failed to encode PNG", e);
        } finally {
            writer.dispose();
        }
    }
}
