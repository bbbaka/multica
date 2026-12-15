package ai.multica.server.storage;

import java.util.Optional;
import java.util.zip.CRC32;

/**
 * Pure header-only image dimension and JPEG EXIF orientation parser.
 * Parses PNG, JPEG (including APP1 EXIF {@code 0x0112} orientation 5..8 dimension swap),
 * GIF, and WebP ({@code VP8 }, {@code VP8L}, and {@code VP8X} chunks) without allocating pixel buffers.
 */
public final class ImageDimensions {
    private static final byte[] PNG_SIG = {(byte) 0x89, 'P', 'N', 'G', 0x0D, 0x0A, 0x1A, 0x0A};
    private static final byte[] EXIF_HEADER = {'E', 'x', 'i', 'f', 0x00, 0x00};

    private ImageDimensions() {}

    /**
     * Displayed pixel width and height of an image.
     */
    public record Size(int width, int height) {}

    record Header(String format, int rawWidth, int rawHeight, int orientation) {
        Size displaySize() {
            if ("jpeg".equals(format) && orientation >= 5) {
                return new Size(rawHeight, rawWidth);
            }
            return new Size(rawWidth, rawHeight);
        }
    }

    /**
     * Parses the browser-displayed dimensions of an image from its header bytes.
     */
    public static Optional<Size> parse(byte[] data) {
        return parseHeader(data).map(Header::displaySize);
    }

    /**
     * Alias for {@link #parse(byte[])} matching Go's {@code imagemetadata.Dimensions}.
     */
    public static Optional<Size> dimensions(byte[] data) {
        return parse(data);
    }

    /**
     * Extracts the JPEG EXIF orientation ({@code 1..8}), returning {@code 1} when {@code data}
     * is not a JPEG or carries no valid IFD0 orientation tag.
     */
    public static int jpegOrientation(byte[] data) {
        if (data == null || data.length < 2 || (data[0] & 0xFF) != 0xFF || (data[1] & 0xFF) != 0xD8) {
            return 1;
        }
        for (int offset = 2; offset + 4 <= data.length; ) {
            if ((data[offset] & 0xFF) != 0xFF) {
                break;
            }
            int marker = data[offset + 1] & 0xFF;
            if (marker == 0xFF) {
                offset++;
                continue;
            }
            if (marker == 0xDA || marker == 0xD9) {
                break;
            }
            if (marker == 0xD8 || marker == 0x01 || (marker >= 0xD0 && marker <= 0xD7)) {
                offset += 2;
                continue;
            }
            int length = beUint16(data, offset + 2);
            int end = offset + 2 + length;
            if (length < 2 || end > data.length) {
                break;
            }
            int payloadStart = offset + 4;
            if (marker == 0xE1 && hasPrefix(data, payloadStart, end, EXIF_HEADER)) {
                return tiffOrientation(data, payloadStart + EXIF_HEADER.length, end);
            }
            offset = end;
        }
        return 1;
    }

    static int tiffOrientation(byte[] data) {
        return data == null ? 1 : tiffOrientation(data, 0, data.length);
    }

    static Optional<Header> parseHeader(byte[] data) {
        if (data == null || data.length < 10) {
            return Optional.empty();
        }
        if (hasPrefix(data, 0, data.length, PNG_SIG)) {
            return parsePng(data);
        }
        if ((data[0] & 0xFF) == 0xFF && (data[1] & 0xFF) == 0xD8) {
            return parseJpeg(data);
        }
        if (isGifSignature(data)) {
            return parseGif(data);
        }
        if (isWebpRiff(data)) {
            return parseWebp(data);
        }
        return Optional.empty();
    }

    private static Optional<Header> parsePng(byte[] data) {
        // 8-byte signature + 4-byte length (13) + 4-byte "IHDR" + 13-byte IHDR + 4-byte CRC = 33 bytes
        if (data.length < 33) {
            return Optional.empty();
        }
        int chunkLen = beInt32(data, 8);
        if (chunkLen != 13 || !matchesFourCc(data, 12, 'I', 'H', 'D', 'R')) {
            return Optional.empty();
        }
        int width = beInt32(data, 16);
        int height = beInt32(data, 20);
        if (width <= 0 || height <= 0) {
            return Optional.empty();
        }
        int bitDepth = data[24] & 0xFF;
        int colorType = data[25] & 0xFF;
        int compression = data[26] & 0xFF;
        int filter = data[27] & 0xFF;
        int interlace = data[28] & 0xFF;
        if (compression != 0 || filter != 0 || (interlace != 0 && interlace != 1)
                || !validPngBitDepthAndColorType(bitDepth, colorType)) {
            return Optional.empty();
        }
        CRC32 crc = new CRC32();
        crc.update(data, 12, 17);
        long expectedCrc = Integer.toUnsignedLong(beInt32(data, 29));
        if (crc.getValue() != expectedCrc) {
            return Optional.empty();
        }
        return Optional.of(new Header("png", width, height, 1));
    }

    private static boolean validPngBitDepthAndColorType(int depth, int colorType) {
        return switch (depth) {
            case 1, 2, 4 -> colorType == 0 || colorType == 3;
            case 8 -> colorType == 0 || colorType == 2 || colorType == 3 || colorType == 4 || colorType == 6;
            case 16 -> colorType == 0 || colorType == 2 || colorType == 4 || colorType == 6;
            default -> false;
        };
    }

    private static Optional<Header> parseGif(byte[] data) {
        if (data.length < 13) {
            return Optional.empty();
        }
        int width = leUint16(data, 6);
        int height = leUint16(data, 8);
        if (width <= 0 || height <= 0) {
            return Optional.empty();
        }
        return Optional.of(new Header("gif", width, height, 1));
    }

    private static Optional<Header> parseJpeg(byte[] data) {
        int offset = 2;
        while (offset < data.length) {
            while (offset < data.length && (data[offset] & 0xFF) != 0xFF) {
                offset++;
            }
            while (offset < data.length && (data[offset] & 0xFF) == 0xFF) {
                offset++;
            }
            if (offset >= data.length) {
                break;
            }
            int marker = data[offset++] & 0xFF;
            if (marker == 0x00) {
                continue;
            }
            if (marker == 0xD9 || marker == 0xDA) {
                break;
            }
            if (marker == 0xD8 || marker == 0x01 || (marker >= 0xD0 && marker <= 0xD7)) {
                continue;
            }
            if (offset + 2 > data.length) {
                break;
            }
            int segLen = beUint16(data, offset);
            if (segLen < 2 || offset + segLen > data.length) {
                break;
            }
            if (isJpegSofMarker(marker)) {
                if (segLen < 8) {
                    return Optional.empty();
                }
                int height = beUint16(data, offset + 3);
                int width = beUint16(data, offset + 5);
                int components = data[offset + 7] & 0xFF;
                if (width <= 0 || height <= 0 || components <= 0) {
                    return Optional.empty();
                }
                return Optional.of(new Header("jpeg", width, height, jpegOrientation(data)));
            }
            offset += segLen;
        }
        return Optional.empty();
    }

    private static boolean isJpegSofMarker(int marker) {
        return marker >= 0xC0 && marker <= 0xCF && marker != 0xC4 && marker != 0xC8 && marker != 0xCC;
    }

    private static Optional<Header> parseWebp(byte[] data) {
        if (data.length < 16) {
            return Optional.empty();
        }
        long riffSize = Integer.toUnsignedLong(leInt32(data, 4));
        if (riffSize < 4) {
            return Optional.empty();
        }
        long declaredEnd = 8L + riffSize;
        long limit = Math.min(data.length, declaredEnd);

        int pos = 12;
        while (pos + 8 <= limit) {
            long chunkLen = Integer.toUnsignedLong(leInt32(data, pos + 4));
            if (chunkLen > declaredEnd - (pos + 8L)) {
                return Optional.empty();
            }
            int payload = pos + 8;
            if (matchesFourCc(data, pos, 'V', 'P', '8', 'X')) {
                if (chunkLen != 10 || payload + 10 > limit) {
                    return Optional.empty();
                }
                int width = leUint24(data, payload + 4) + 1;
                int height = leUint24(data, payload + 7) + 1;
                if (width <= 0 || height <= 0 || (long) width * (long) height > Integer.MAX_VALUE) {
                    return Optional.empty();
                }
                return Optional.of(new Header("webp", width, height, 1));
            }
            if (matchesFourCc(data, pos, 'V', 'P', '8', ' ')) {
                if (chunkLen < 10 || payload + 10 > limit) {
                    return Optional.empty();
                }
                // Bit 0 of frame tag is 0 for keyframes; bytes 3..5 carry the 0x9D 0x01 0x2A sync code.
                boolean keyFrame = (data[payload] & 0x01) == 0;
                if (!keyFrame
                        || (data[payload + 3] & 0xFF) != 0x9D
                        || (data[payload + 4] & 0xFF) != 0x01
                        || (data[payload + 5] & 0xFF) != 0x2A) {
                    return Optional.empty();
                }
                int width = ((data[payload + 7] & 0x3F) << 8) | (data[payload + 6] & 0xFF);
                int height = ((data[payload + 9] & 0x3F) << 8) | (data[payload + 8] & 0xFF);
                if (width <= 0 || height <= 0) {
                    return Optional.empty();
                }
                return Optional.of(new Header("webp", width, height, 1));
            }
            if (matchesFourCc(data, pos, 'V', 'P', '8', 'L')) {
                if (chunkLen < 5 || payload + 5 > limit) {
                    return Optional.empty();
                }
                if ((data[payload] & 0xFF) != 0x2F) {
                    return Optional.empty();
                }
                int bits = leInt32(data, payload + 1);
                int version = (bits >>> 29) & 0x07;
                if (version != 0) {
                    return Optional.empty();
                }
                int width = (bits & 0x3FFF) + 1;
                int height = ((bits >>> 14) & 0x3FFF) + 1;
                return Optional.of(new Header("webp", width, height, 1));
            }
            long next = payload + chunkLen + (chunkLen & 1L);
            if (next > limit || next > Integer.MAX_VALUE) {
                break;
            }
            pos = (int) next;
        }
        return Optional.empty();
    }

    private static int tiffOrientation(byte[] data, int start, int end) {
        int len = end - start;
        if (len < 8) {
            return 1;
        }
        boolean bigEndian;
        if (data[start] == 'I' && data[start + 1] == 'I') {
            bigEndian = false;
        } else if (data[start] == 'M' && data[start + 1] == 'M') {
            bigEndian = true;
        } else {
            return 1;
        }
        if (uint16(data, start + 2, bigEndian) != 42) {
            return 1;
        }
        long ifdOffset = uint32(data, start + 4, bigEndian);
        if (ifdOffset < 8 || ifdOffset + 2 > len) {
            return 1;
        }
        int count = uint16(data, start + (int) ifdOffset, bigEndian);
        for (int i = 0; i < count; i++) {
            long entryRel = ifdOffset + 2L + (long) i * 12L;
            if (entryRel + 12 > len) {
                return 1;
            }
            int entry = start + (int) entryRel;
            if (uint16(data, entry, bigEndian) != 0x0112) {
                continue;
            }
            if (uint16(data, entry + 2, bigEndian) != 3 || uint32(data, entry + 4, bigEndian) != 1L) {
                return 1;
            }
            int value = uint16(data, entry + 8, bigEndian);
            return (value >= 1 && value <= 8) ? value : 1;
        }
        return 1;
    }

    private static boolean isGifSignature(byte[] data) {
        return data.length >= 6
                && data[0] == 'G'
                && data[1] == 'I'
                && data[2] == 'F'
                && data[3] == '8'
                && (data[4] == '7' || data[4] == '9')
                && data[5] == 'a';
    }

    private static boolean isWebpRiff(byte[] data) {
        return data.length >= 12
                && matchesFourCc(data, 0, 'R', 'I', 'F', 'F')
                && matchesFourCc(data, 8, 'W', 'E', 'B', 'P');
    }

    private static boolean matchesFourCc(byte[] data, int offset, char a, char b, char c, char d) {
        return data[offset] == (byte) a
                && data[offset + 1] == (byte) b
                && data[offset + 2] == (byte) c
                && data[offset + 3] == (byte) d;
    }

    private static boolean hasPrefix(byte[] data, int start, int end, byte[] prefix) {
        if (end - start < prefix.length) {
            return false;
        }
        for (int i = 0; i < prefix.length; i++) {
            if (data[start + i] != prefix[i]) {
                return false;
            }
        }
        return true;
    }

    private static int uint16(byte[] data, int offset, boolean bigEndian) {
        return bigEndian ? beUint16(data, offset) : leUint16(data, offset);
    }

    private static long uint32(byte[] data, int offset, boolean bigEndian) {
        return Integer.toUnsignedLong(bigEndian ? beInt32(data, offset) : leInt32(data, offset));
    }

    private static int beUint16(byte[] data, int offset) {
        return ((data[offset] & 0xFF) << 8) | (data[offset + 1] & 0xFF);
    }

    private static int leUint16(byte[] data, int offset) {
        return (data[offset] & 0xFF) | ((data[offset + 1] & 0xFF) << 8);
    }

    private static int leUint24(byte[] data, int offset) {
        return (data[offset] & 0xFF) | ((data[offset + 1] & 0xFF) << 8) | ((data[offset + 2] & 0xFF) << 16);
    }

    private static int beInt32(byte[] data, int offset) {
        return ((data[offset] & 0xFF) << 24)
                | ((data[offset + 1] & 0xFF) << 16)
                | ((data[offset + 2] & 0xFF) << 8)
                | (data[offset + 3] & 0xFF);
    }

    private static int leInt32(byte[] data, int offset) {
        return (data[offset] & 0xFF)
                | ((data[offset + 1] & 0xFF) << 8)
                | ((data[offset + 2] & 0xFF) << 16)
                | ((data[offset + 3] & 0xFF) << 24);
    }
}
