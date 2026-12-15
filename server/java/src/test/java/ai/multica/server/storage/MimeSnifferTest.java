package ai.multica.server.storage;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.Arrays;
import org.junit.jupiter.api.Test;

class MimeSnifferTest {

    @Test
    void detectContentTypeMatchesGoWhatwgSnifferAcrossFormats() {
        assertThat(MimeSniffer.detectContentType(new byte[0])).isEqualTo("text/plain; charset=utf-8");
        assertThat(MimeSniffer.detectContentType(null)).isEqualTo("text/plain; charset=utf-8");
        assertThat(MimeSniffer.detectContentType("hello, multica\n".getBytes(UTF_8)))
                .isEqualTo("text/plain; charset=utf-8");

        // HTML tags (case-insensitive, leading whitespace skipped, requires ' ' or '>' terminator).
        assertThat(MimeSniffer.detectContentType("  \n\t<!doctype html><html>".getBytes(UTF_8)))
                .isEqualTo("text/html; charset=utf-8");
        assertThat(MimeSniffer.detectContentType("<Script src='a.js'>".getBytes(UTF_8)))
                .isEqualTo("text/html; charset=utf-8");
        assertThat(MimeSniffer.detectContentType("<!-- comment -->".getBytes(UTF_8)))
                .isEqualTo("text/html; charset=utf-8");
        assertThat(MimeSniffer.detectContentType("<htmlx>".getBytes(UTF_8)))
                .isEqualTo("text/plain; charset=utf-8");

        // XML, PDF, PostScript, UTF BOMs.
        assertThat(MimeSniffer.detectContentType(" \r\n<?xml version=\"1.0\"?>".getBytes(UTF_8)))
                .isEqualTo("text/xml; charset=utf-8");
        assertThat(MimeSniffer.detectContentType("%PDF-1.7\n".getBytes(UTF_8)))
                .isEqualTo("application/pdf");
        assertThat(MimeSniffer.detectContentType("%!PS-Adobe-3.0".getBytes(UTF_8)))
                .isEqualTo("application/postscript");
        assertThat(MimeSniffer.detectContentType(new byte[] {(byte) 0xFE, (byte) 0xFF, 0x00, 0x41}))
                .isEqualTo("text/plain; charset=utf-16be");
        assertThat(MimeSniffer.detectContentType(new byte[] {(byte) 0xFF, (byte) 0xFE, 0x41, 0x00}))
                .isEqualTo("text/plain; charset=utf-16le");
        assertThat(MimeSniffer.detectContentType(new byte[] {(byte) 0xEF, (byte) 0xBB, (byte) 0xBF, 'a'}))
                .isEqualTo("text/plain; charset=utf-8");

        // Images.
        assertThat(MimeSniffer.detectContentType(new byte[] {0x00, 0x00, 0x01, 0x00, 0x01}))
                .isEqualTo("image/x-icon");
        assertThat(MimeSniffer.detectContentType("BMxxxx".getBytes(UTF_8))).isEqualTo("image/bmp");
        assertThat(MimeSniffer.detectContentType("GIF87a...".getBytes(UTF_8))).isEqualTo("image/gif");
        assertThat(MimeSniffer.detectContentType("GIF89a...".getBytes(UTF_8))).isEqualTo("image/gif");
        assertThat(MimeSniffer.detectContentType("RIFF\u0000\u0000\u0000\u0000WEBPVP8 ".getBytes(UTF_8)))
                .isEqualTo("image/webp");
        assertThat(MimeSniffer.detectContentType(new byte[] {(byte) 0x89, 'P', 'N', 'G', 0x0D, 0x0A, 0x1A, 0x0A}))
                .isEqualTo("image/png");
        assertThat(MimeSniffer.detectContentType(new byte[] {(byte) 0xFF, (byte) 0xD8, (byte) 0xFF, (byte) 0xE0}))
                .isEqualTo("image/jpeg");

        // Audio & video (including ISO BMFF ftyp mp4 box).
        assertThat(MimeSniffer.detectContentType("ID3\u0003\u0000".getBytes(UTF_8))).isEqualTo("audio/mpeg");
        assertThat(MimeSniffer.detectContentType("OggS\u0000\u0002".getBytes(UTF_8))).isEqualTo("application/ogg");
        assertThat(MimeSniffer.detectContentType("RIFF\u0000\u0000\u0000\u0000WAVE".getBytes(UTF_8)))
                .isEqualTo("audio/wave");
        assertThat(MimeSniffer.detectContentType("RIFF\u0000\u0000\u0000\u0000AVI ".getBytes(UTF_8)))
                .isEqualTo("video/avi");
        byte[] mp4 = {
            0x00, 0x00, 0x00, 0x14, 'f', 't', 'y', 'p', 'i', 's', 'o', 'm', 0x00, 0x00, 0x02, 0x00, 'm', 'p', '4', '2'
        };
        assertThat(MimeSniffer.detectContentType(mp4)).isEqualTo("video/mp4");
        assertThat(MimeSniffer.detectContentType(new byte[] {0x1A, 0x45, (byte) 0xDF, (byte) 0xA3}))
                .isEqualTo("video/webm");

        // Archives, fonts, WASM, and binary fallback.
        assertThat(MimeSniffer.detectContentType(new byte[] {0x1F, (byte) 0x8B, 0x08, 0x00}))
                .isEqualTo("application/x-gzip");
        assertThat(MimeSniffer.detectContentType(new byte[] {'P', 'K', 0x03, 0x04}))
                .isEqualTo("application/zip");
        assertThat(MimeSniffer.detectContentType("wOF2xxxx".getBytes(UTF_8))).isEqualTo("font/woff2");
        assertThat(MimeSniffer.detectContentType(new byte[] {0x00, 0x61, 0x73, 0x6D, 0x01, 0x00, 0x00, 0x00}))
                .isEqualTo("application/wasm");
        assertThat(MimeSniffer.detectContentType(new byte[] {0x01, 0x02, 0x03, 0x04}))
                .isEqualTo("application/octet-stream");
    }

    @Test
    void snifferOnlyExaminesFirst512Bytes() {
        byte[] padded = new byte[600];
        Arrays.fill(padded, (byte) 'a');
        // Binary byte at index 512 (the 513th byte) must be ignored.
        padded[512] = 0x00;
        assertThat(MimeSniffer.detectContentType(padded)).isEqualTo("text/plain; charset=utf-8");

        // Binary byte at index 511 (inside first 512 bytes) flips detection to octet-stream.
        padded[511] = 0x00;
        assertThat(MimeSniffer.detectContentType(padded)).isEqualTo("application/octet-stream");
    }

    @Test
    void extensionOverridesApplyCaseInsensitivelyWithoutMatchingParentDirectoryDots() {
        byte[] svgXml = "<?xml version=\"1.0\"?><svg xmlns=\"http://www.w3.org/2000/svg\"/>".getBytes(UTF_8);
        assertThat(MimeSniffer.detectContentType(svgXml)).isEqualTo("text/xml; charset=utf-8");
        assertThat(MimeSniffer.sniff(svgXml, "icon.SVG")).isEqualTo("image/svg+xml");

        byte[] plain = "body { color: red; }".getBytes(UTF_8);
        assertThat(MimeSniffer.sniff(plain, "theme.css")).isEqualTo("text/css");
        assertThat(MimeSniffer.sniff(plain, "app.js")).isEqualTo("application/javascript");
        assertThat(MimeSniffer.sniff(plain, "module.MJS")).isEqualTo("application/javascript");
        assertThat(MimeSniffer.sniff("{\"ok\":true}".getBytes(UTF_8), "data.json")).isEqualTo("application/json");
        assertThat(MimeSniffer.sniff(new byte[] {1, 2, 3}, "module.wasm")).isEqualTo("application/wasm");

        // Dot in directory name must not be treated as a file extension.
        assertThat(MimeSniffer.sniff(plain, "dir.svg/readme")).isEqualTo("text/plain; charset=utf-8");
    }
}
