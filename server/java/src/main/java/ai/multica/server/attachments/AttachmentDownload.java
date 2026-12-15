package ai.multica.server.attachments;

import static java.nio.charset.StandardCharsets.US_ASCII;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.SeekableByteChannel;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Proxy download streaming supporting both seekable local channels ({@code http.ServeContent} semantics,
 * including multi-range {@code multipart/byteranges}, {@code If-Match}, {@code If-None-Match}, and {@code If-Range})
 * and forward-only non-seekable S3 streams ({@code serveProxyRange} single-range semantics).
 */
final class AttachmentDownload {
    private static final Pattern WILDCARD = Pattern.compile("^(?:(?:W/)?\"[!#-~\\x80-\\xff]*\"|[,\\t ])*+\\*");

    @FunctionalInterface
    interface JsonErrorWriter {
        void write(HttpServletResponse response, int status, String message) throws IOException;
    }

    enum RangeOutcome {
        SATISFIABLE,
        UNSATISFIABLE,
        UNSUPPORTED
    }

    record SingleRange(long start, long length, RangeOutcome outcome) {}

    private record Slice(long start, long length) {
        String range(long size) {
            return "bytes " + start + "-" + (start + length - 1) + "/" + size;
        }
    }

    private static final class NoOverlap extends IllegalArgumentException {}

    private AttachmentDownload() {}

    static void write(
            HttpServletRequest request,
            HttpServletResponse response,
            SeekableByteChannel file,
            String contentType,
            String filename,
            boolean force)
            throws IOException {
        String type = normalizeContentType(contentType);
        response.setHeader("Content-Disposition", AttachmentPreview.disposition(type, filename, force));
        String ifMatch = request.getHeader("If-Match");
        String ifNoneMatch = request.getHeader("If-None-Match");
        if (ifMatch != null && !ifMatch.isEmpty() && !WILDCARD.matcher(ifMatch).find()) {
            response.setHeader("Cache-Control", "no-store");
            response.setContentType(type);
            response.setStatus(412);
            return;
        }
        if (ifNoneMatch != null && WILDCARD.matcher(ifNoneMatch).find()) {
            response.setHeader("Cache-Control", "no-store");
            response.setStatus(304);
            return;
        }
        long size = file.size();
        String ifRange = request.getHeader("If-Range");
        List<Slice> ranges;
        try {
            ranges = slices(ifRange == null || ifRange.isEmpty() ? request.getHeader("Range") : null, size);
        } catch (IllegalArgumentException invalid) {
            boolean missed = invalid instanceof NoOverlap;
            response.setHeader("Cache-Control", "no-store");
            if (missed) {
                response.setHeader("Content-Range", "bytes */" + size);
            }
            response.setStatus(416);
            response.setContentType("text/plain; charset=utf-8");
            byte[] error = (missed ? "invalid range: failed to overlap\n" : "invalid range\n").getBytes(US_ASCII);
            response.setContentLength(error.length);
            response.getOutputStream().write(error);
            return;
        }
        response.setHeader("Cache-Control", "no-store");
        response.setHeader("Accept-Ranges", "bytes");
        response.setStatus(ranges.isEmpty() ? 200 : 206);
        var buffer = ByteBuffer.allocate(64 << 10);
        if (ranges.size() <= 1) {
            Slice slice = ranges.isEmpty() ? new Slice(0, size) : ranges.getFirst();
            if (!ranges.isEmpty()) {
                response.setHeader("Content-Range", slice.range(size));
            }
            response.setContentType(type);
            response.setContentLengthLong(slice.length());
            copy(file, response.getOutputStream(), slice, buffer);
            return;
        }

        String boundary = UUID.randomUUID().toString();
        response.setContentType("multipart/byteranges; boundary=" + boundary);
        byte[] end = ("\r\n--" + boundary + "--\r\n").getBytes(US_ASCII);
        var headers = new ArrayList<byte[]>();
        long total = end.length;
        for (var slice : ranges) {
            byte[] header = ((headers.isEmpty() ? "" : "\r\n")
                            + "--"
                            + boundary
                            + "\r\nContent-Range: "
                            + slice.range(size)
                            + "\r\nContent-Type: "
                            + type
                            + "\r\n\r\n")
                    .getBytes(US_ASCII);
            headers.add(header);
            total = Math.addExact(total, header.length + slice.length());
        }
        response.setContentLengthLong(total);
        OutputStream out = response.getOutputStream();
        for (int i = 0; i < ranges.size(); i++) {
            out.write(headers.get(i));
            copy(file, out, ranges.get(i), buffer);
        }
        out.write(end);
    }

    static void writeNonSeekable(
            HttpServletRequest request,
            HttpServletResponse response,
            InputStream stream,
            long totalSize,
            String contentType,
            String filename,
            boolean force,
            JsonErrorWriter errorWriter)
            throws IOException {
        String type = normalizeContentType(contentType);
        response.setHeader("Content-Disposition", AttachmentPreview.disposition(type, filename, force));
        response.setHeader("Cache-Control", "no-store");
        response.setHeader("Accept-Ranges", "bytes");

        String rawRange = request.getHeader("Range");
        String rangeHeader = rawRange == null ? "" : rawRange.strip();

        boolean serveFull = rangeHeader.isEmpty() || totalSize < 0;
        long start = 0L;
        long length = 0L;
        if (!serveFull) {
            SingleRange parsed = parseSingleByteRange(rangeHeader, totalSize);
            switch (parsed.outcome()) {
                case UNSUPPORTED -> serveFull = true;
                case UNSATISFIABLE -> {
                    response.setHeader("Content-Range", "bytes */" + totalSize);
                    errorWriter.write(response, 416, "requested range not satisfiable");
                    return;
                }
                case SATISFIABLE -> {
                    start = parsed.start();
                    length = parsed.length();
                }
            }
        }

        if (serveFull) {
            response.setContentType(type);
            if (totalSize >= 0) {
                response.setContentLengthLong(totalSize);
            }
            response.setStatus(200);
            stream.transferTo(response.getOutputStream());
            return;
        }

        if (start > 0) {
            try {
                skipFully(stream, start);
            } catch (IOException e) {
                errorWriter.write(response, 502, "failed to read attachment range");
                return;
            }
        }
        response.setContentType(type);
        response.setHeader("Content-Range", "bytes " + start + "-" + (start + length - 1) + "/" + totalSize);
        response.setContentLengthLong(length);
        response.setStatus(206);
        copyStreamBounded(stream, response.getOutputStream(), length);
    }

    static SingleRange parseSingleByteRange(String header, long size) {
        if (header == null || !header.startsWith("bytes=")) {
            return new SingleRange(0, 0, RangeOutcome.UNSATISFIABLE);
        }
        String spec = header.substring("bytes=".length()).strip();
        if (spec.isEmpty()) {
            return new SingleRange(0, 0, RangeOutcome.UNSATISFIABLE);
        }
        if (spec.contains(",")) {
            return new SingleRange(0, 0, RangeOutcome.UNSUPPORTED);
        }
        int dash = spec.indexOf('-');
        if (dash < 0) {
            return new SingleRange(0, 0, RangeOutcome.UNSATISFIABLE);
        }
        String startStr = spec.substring(0, dash).strip();
        String endStr = spec.substring(dash + 1).strip();

        if (startStr.isEmpty()) {
            if (endStr.isEmpty()) {
                return new SingleRange(0, 0, RangeOutcome.UNSATISFIABLE);
            }
            long n;
            try {
                n = Long.parseLong(endStr);
            } catch (NumberFormatException e) {
                return new SingleRange(0, 0, RangeOutcome.UNSATISFIABLE);
            }
            if (n <= 0) {
                return new SingleRange(0, 0, RangeOutcome.UNSATISFIABLE);
            }
            if (size == 0) {
                return new SingleRange(0, 0, RangeOutcome.UNSUPPORTED);
            }
            long clamped = Math.min(n, size);
            return new SingleRange(size - clamped, clamped, RangeOutcome.SATISFIABLE);
        }

        long s;
        try {
            s = Long.parseLong(startStr);
        } catch (NumberFormatException e) {
            return new SingleRange(0, 0, RangeOutcome.UNSATISFIABLE);
        }
        if (s < 0) {
            return new SingleRange(0, 0, RangeOutcome.UNSATISFIABLE);
        }
        if (s >= size) {
            if (size == 0) {
                return new SingleRange(0, 0, RangeOutcome.UNSUPPORTED);
            }
            return new SingleRange(0, 0, RangeOutcome.UNSATISFIABLE);
        }
        if (endStr.isEmpty()) {
            return new SingleRange(s, size - s, RangeOutcome.SATISFIABLE);
        }
        long e;
        try {
            e = Long.parseLong(endStr);
        } catch (NumberFormatException ex) {
            return new SingleRange(0, 0, RangeOutcome.UNSATISFIABLE);
        }
        if (e < s) {
            return new SingleRange(0, 0, RangeOutcome.UNSATISFIABLE);
        }
        long clampedEnd = Math.min(e, size - 1);
        return new SingleRange(s, clampedEnd - s + 1, RangeOutcome.SATISFIABLE);
    }

    private static String normalizeContentType(String contentType) {
        if (contentType == null
                || contentType.isEmpty()
                || contentType.chars().anyMatch(c -> c < 32 || c >= 127)) {
            return "application/octet-stream";
        }
        return contentType;
    }

    private static void skipFully(InputStream in, long toSkip) throws IOException {
        byte[] buf = new byte[(int) Math.min(64 << 10, toSkip)];
        long remaining = toSkip;
        while (remaining > 0) {
            int n = in.read(buf, 0, (int) Math.min(buf.length, remaining));
            if (n < 0) {
                throw new EOFException("short attachment stream before range start");
            }
            remaining -= n;
        }
    }

    private static void copyStreamBounded(InputStream in, OutputStream out, long length) throws IOException {
        byte[] buf = new byte[(int) Math.min(64 << 10, Math.max(1L, length))];
        long remaining = length;
        while (remaining > 0) {
            int n = in.read(buf, 0, (int) Math.min(buf.length, remaining));
            if (n < 0) {
                throw new EOFException("short attachment stream during range copy");
            }
            out.write(buf, 0, n);
            remaining -= n;
        }
    }

    private static void copy(SeekableByteChannel file, OutputStream out, Slice slice, ByteBuffer buffer)
            throws IOException {
        file.position(slice.start());
        long remaining = slice.length();
        while (remaining > 0) {
            buffer.clear().limit((int) Math.min(buffer.capacity(), remaining));
            int count = file.read(buffer);
            if (count < 0) {
                throw new EOFException("short attachment object");
            }
            out.write(buffer.array(), 0, count);
            remaining -= count;
        }
    }

    private static List<Slice> slices(String header, long size) {
        if (header == null || header.isEmpty()) {
            return List.of();
        }
        if (!header.startsWith("bytes=")) {
            throw new IllegalArgumentException();
        }
        List<Slice> slices = new ArrayList<>();
        boolean missed = false;
        long remaining = size;
        for (String raw : header.substring(6).split(",")) {
            String value = raw.trim();
            if (value.isEmpty()) {
                continue;
            }
            int dash = value.indexOf('-');
            if (dash < 0) {
                throw new IllegalArgumentException();
            }
            String first = value.substring(0, dash).trim();
            String last = value.substring(dash + 1).trim();
            Slice slice;
            if (first.isEmpty()) {
                long length = Math.min(size, number(last));
                slice = new Slice(size - length, length);
            } else {
                long start = number(first);
                if (start >= size) {
                    missed = true;
                    continue;
                }
                long end = last.isEmpty() ? size - 1 : Math.min(size - 1, number(last));
                if (end < start) {
                    throw new IllegalArgumentException();
                }
                slice = new Slice(start, end - start + 1);
            }
            if (remaining >= 0) {
                remaining -= slice.length();
            }
            slices.add(slice);
        }
        if (missed && slices.isEmpty() && size > 0) {
            throw new NoOverlap();
        }
        // Go ignores multipart requests whose combined length exceeds the entire file.
        return remaining < 0 ? List.of() : slices;
    }

    private static long number(String value) {
        if (!value.matches("\\+?[0-9]+")) {
            throw new IllegalArgumentException();
        }
        return Long.parseLong(value);
    }
}
