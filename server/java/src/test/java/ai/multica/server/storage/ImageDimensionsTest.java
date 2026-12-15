package ai.multica.server.storage;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.assertj.core.api.Assertions.assertThat;

import java.awt.image.BufferedImage;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.zip.CRC32;
import javax.imageio.ImageIO;
import javax.imageio.stream.MemoryCacheImageOutputStream;
import org.junit.jupiter.api.Test;

class ImageDimensionsTest {

    @Test
    void parsesEncodedPngJpegAndGifHeaders() throws Exception {
        BufferedImage rgb = new BufferedImage(80, 40, BufferedImage.TYPE_INT_RGB);
        for (String format : new String[] {"png", "jpeg", "gif"}) {
            byte[] encoded = encodeImage(rgb, format);
            assertThat(ImageDimensions.parse(encoded))
                    .as("format %s", format)
                    .contains(new ImageDimensions.Size(80, 40));
        }

        assertThat(ImageDimensions.parse(null)).isEmpty();
        assertThat(ImageDimensions.parse("not an image".getBytes(US_ASCII))).isEmpty();
        assertThat(ImageDimensions.parse(new byte[] {(byte) 0x89, 'P', 'N', 'G', 0x0D, 0x0A, 0x1A, 0x0A}))
                .isEmpty();
    }

    @Test
    void parsesHugePngHeaderWithoutAllocatingPixelsAndVerifiesIhdrCrc() {
        byte[] headerOnly = pngHeaderOnly(100_000, 50_000);
        assertThat(ImageDimensions.parse(headerOnly)).contains(new ImageDimensions.Size(100_000, 50_000));

        // Flipping a CRC bit invalidates the PNG IHDR chunk.
        byte[] badCrc = headerOnly.clone();
        badCrc[badCrc.length - 1] ^= 0x01;
        assertThat(ImageDimensions.parse(badCrc)).isEmpty();
    }

    @Test
    void swapsJpegDimensionsForExifOrientationsFiveThroughEightInBothByteOrders() throws Exception {
        byte[] baseJpeg = encodeImage(new BufferedImage(80, 40, BufferedImage.TYPE_INT_RGB), "jpeg");
        for (ByteOrder order : new ByteOrder[] {ByteOrder.BIG_ENDIAN, ByteOrder.LITTLE_ENDIAN}) {
            for (int orientation = 1; orientation <= 8; orientation++) {
                byte[] withExif = withJpegOrientation(baseJpeg, orientation, order);
                assertThat(ImageDimensions.jpegOrientation(withExif)).isEqualTo(orientation);
                ImageDimensions.Size expected = orientation >= 5
                        ? new ImageDimensions.Size(40, 80)
                        : new ImageDimensions.Size(80, 40);
                assertThat(ImageDimensions.parse(withExif)).contains(expected);
            }
        }
    }

    @Test
    void malformedExifPayloadsFallbackToOrientationOne() {
        assertThat(ImageDimensions.tiffOrientation(null)).isEqualTo(1);
        assertThat(ImageDimensions.tiffOrientation("Exif".getBytes(US_ASCII))).isEqualTo(1);
        assertThat(ImageDimensions.tiffOrientation(
                        new byte[] {'M', 'M', 0x00, 0x2A, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF}))
                .isEqualTo(1);
        assertThat(ImageDimensions.tiffOrientation(
                        new byte[] {'I', 'I', 0x2A, 0x00, 0x08, 0x00, 0x00, 0x00, (byte) 0xFF, (byte) 0xFF}))
                .isEqualTo(1);
    }

    @Test
    void parsesWebpVp8LossyVp8lLosslessAndVp8xExtendedChunks() {
        // 1. VP8 (lossy keyframe): 640 x 360
        byte[] vp8Payload = new byte[10];
        vp8Payload[0] = 0x00; // bit 0 == 0 -> keyframe
        vp8Payload[3] = (byte) 0x9D;
        vp8Payload[4] = 0x01;
        vp8Payload[5] = 0x2A;
        vp8Payload[6] = (byte) (640 & 0xFF);
        vp8Payload[7] = (byte) ((640 >>> 8) & 0x3F);
        vp8Payload[8] = (byte) (360 & 0xFF);
        vp8Payload[9] = (byte) ((360 >>> 8) & 0x3F);
        assertThat(ImageDimensions.parse(wrapRiffWebp("VP8 ", vp8Payload)))
                .contains(new ImageDimensions.Size(640, 360));

        // Non-keyframe VP8 (bit 0 == 1) must be rejected.
        byte[] nonKeyframe = vp8Payload.clone();
        nonKeyframe[0] = 0x01;
        assertThat(ImageDimensions.parse(wrapRiffWebp("VP8 ", nonKeyframe))).isEmpty();

        // 2. VP8L (lossless): 1920 x 1080
        int wMinus1 = 1920 - 1;
        int hMinus1 = 1080 - 1;
        int packed = (wMinus1 & 0x3FFF) | ((hMinus1 & 0x3FFF) << 14) | (1 << 28); // alpha=1, version=0
        ByteBuffer vp8l = ByteBuffer.allocate(5).order(ByteOrder.LITTLE_ENDIAN);
        vp8l.put((byte) 0x2F).putInt(packed);
        assertThat(ImageDimensions.parse(wrapRiffWebp("VP8L", vp8l.array())))
                .contains(new ImageDimensions.Size(1920, 1080));

        // 3. VP8X (extended, preceded by an odd-sized JUNK chunk to exercise RIFF even-byte padding): 3840 x 2160
        byte[] vp8x = new byte[10];
        vp8x[0] = 0x10; // alpha flag
        putLe24(vp8x, 4, 3840 - 1);
        putLe24(vp8x, 7, 2160 - 1);
        byte[] oddJunk = new byte[] {1, 2, 3}; // 3 bytes + 1 pad byte
        ByteBuffer riff = ByteBuffer.allocate(12 + 8 + 4 + 8 + 10).order(ByteOrder.LITTLE_ENDIAN);
        riff.put("RIFF".getBytes(US_ASCII))
                .putInt(4 + 8 + 4 + 8 + 10)
                .put("WEBP".getBytes(US_ASCII))
                .put("JUNK".getBytes(US_ASCII))
                .putInt(oddJunk.length)
                .put(oddJunk)
                .put((byte) 0) // RIFF pad byte
                .put("VP8X".getBytes(US_ASCII))
                .putInt(vp8x.length)
                .put(vp8x);
        assertThat(ImageDimensions.parse(riff.array())).contains(new ImageDimensions.Size(3840, 2160));
    }

    static byte[] encodeImage(BufferedImage img, String format) throws Exception {
        try (var baos = new ByteArrayOutputStream();
                var ios = new MemoryCacheImageOutputStream(baos)) {
            assertThat(ImageIO.write(img, format, ios)).isTrue();
            ios.flush();
            return baos.toByteArray();
        }
    }

    static byte[] pngHeaderOnly(int width, int height) {
        ByteBuffer chunk = ByteBuffer.allocate(17).order(ByteOrder.BIG_ENDIAN);
        chunk.put("IHDR".getBytes(US_ASCII));
        chunk.putInt(width);
        chunk.putInt(height);
        chunk.put((byte) 8); // bit depth
        chunk.put((byte) 2); // truecolor
        chunk.put((byte) 0); // compression
        chunk.put((byte) 0); // filter
        chunk.put((byte) 0); // interlace
        byte[] chunkBytes = chunk.array();

        CRC32 crc = new CRC32();
        crc.update(chunkBytes);

        ByteBuffer png = ByteBuffer.allocate(33).order(ByteOrder.BIG_ENDIAN);
        png.put(new byte[] {(byte) 0x89, 'P', 'N', 'G', 0x0D, 0x0A, 0x1A, 0x0A});
        png.putInt(13);
        png.put(chunkBytes);
        png.putInt((int) crc.getValue());
        return png.array();
    }

    static byte[] withJpegOrientation(byte[] jpeg, int orientation, ByteOrder order) {
        ByteBuffer tiff = ByteBuffer.allocate(26).order(order);
        tiff.put(order == ByteOrder.LITTLE_ENDIAN ? new byte[] {'I', 'I'} : new byte[] {'M', 'M'});
        tiff.putShort((short) 42);
        tiff.putInt(8);
        tiff.putShort((short) 1);
        tiff.putShort((short) 0x0112);
        tiff.putShort((short) 3);
        tiff.putInt(1);
        tiff.putShort((short) orientation);
        tiff.putShort((short) 0);
        tiff.putInt(0);

        byte[] tiffBytes = tiff.array();
        int app1Length = 2 + 6 + tiffBytes.length;
        ByteBuffer out = ByteBuffer.allocate(4 + 2 + 6 + tiffBytes.length + (jpeg.length - 2));
        out.put(new byte[] {(byte) 0xFF, (byte) 0xD8, (byte) 0xFF, (byte) 0xE1});
        out.putShort((short) app1Length);
        out.put(new byte[] {'E', 'x', 'i', 'f', 0x00, 0x00});
        out.put(tiffBytes);
        out.put(jpeg, 2, jpeg.length - 2);
        return out.array();
    }

    private static byte[] wrapRiffWebp(String fourCc, byte[] chunkData) {
        int padded = chunkData.length + (chunkData.length & 1);
        ByteBuffer buf = ByteBuffer.allocate(12 + 8 + padded).order(ByteOrder.LITTLE_ENDIAN);
        buf.put("RIFF".getBytes(US_ASCII));
        buf.putInt(4 + 8 + padded);
        buf.put("WEBP".getBytes(US_ASCII));
        buf.put(fourCc.getBytes(US_ASCII));
        buf.putInt(chunkData.length);
        buf.put(chunkData);
        if ((chunkData.length & 1) == 1) {
            buf.put((byte) 0);
        }
        return buf.array();
    }

    private static void putLe24(byte[] dst, int offset, int value) {
        dst[offset] = (byte) (value & 0xFF);
        dst[offset + 1] = (byte) ((value >>> 8) & 0xFF);
        dst[offset + 2] = (byte) ((value >>> 16) & 0xFF);
    }
}
