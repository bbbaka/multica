package ai.multica.server.storage;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class ContentDispositionsTest {

    @Test
    void inlineContentTypesAllowMediaAndPdfWhileBlockingSvgAndHtml() {
        assertThat(ContentDispositions.isInlineContentType("image/png")).isTrue();
        assertThat(ContentDispositions.isInlineContentType("image/jpeg")).isTrue();
        assertThat(ContentDispositions.isInlineContentType("image/gif")).isTrue();
        assertThat(ContentDispositions.isInlineContentType("image/webp")).isTrue();
        assertThat(ContentDispositions.isInlineContentType("video/mp4")).isTrue();
        assertThat(ContentDispositions.isInlineContentType("audio/mpeg")).isTrue();
        assertThat(ContentDispositions.isInlineContentType("application/pdf")).isTrue();
        assertThat(ContentDispositions.isInlineContentType("IMAGE/PNG")).isTrue();
        assertThat(ContentDispositions.isInlineContentType("image/png; foo=bar")).isTrue();
        assertThat(ContentDispositions.isInlineContentType("  application/pdf  ")).isTrue();

        // SVG must never render inline due to stored XSS risk.
        assertThat(ContentDispositions.isInlineContentType("image/svg+xml")).isFalse();
        assertThat(ContentDispositions.isInlineContentType("IMAGE/SVG+XML")).isFalse();
        assertThat(ContentDispositions.isInlineContentType("Image/Svg+Xml")).isFalse();
        assertThat(ContentDispositions.isInlineContentType("image/svg+xml; charset=utf-8")).isFalse();
        assertThat(ContentDispositions.isInlineContentType("image/svg+xml;charset=utf-8")).isFalse();
        assertThat(ContentDispositions.isInlineContentType("  image/svg+xml  ")).isFalse();

        assertThat(ContentDispositions.isInlineContentType("text/html")).isFalse();
        assertThat(ContentDispositions.isInlineContentType("application/octet-stream")).isFalse();
        assertThat(ContentDispositions.isInlineContentType("text/plain")).isFalse();
        assertThat(ContentDispositions.isInlineContentType("")).isFalse();
        assertThat(ContentDispositions.isInlineContentType(null)).isFalse();
    }

    @Test
    void contentDispositionSanitizesAsciiFilenamesWithoutRfc5987Parameter() {
        assertThat(ContentDispositions.contentDisposition("image/png", "nice\"file;.png"))
                .isEqualTo("inline; filename=\"nice_file_.png\"");
        assertThat(ContentDispositions.contentDisposition("text/plain", "notes.txt"))
                .isEqualTo("attachment; filename=\"notes.txt\"");
        assertThat(ContentDispositions.contentDisposition("image/svg+xml", "logo.svg"))
                .isEqualTo("attachment; filename=\"logo.svg\"");
        assertThat(ContentDispositions.contentDisposition("IMAGE/SVG+XML ; charset=utf-8", "a\"b;\\c\r\n\0\u007f.svg"))
                .isEqualTo("attachment; filename=\"a_b__c____.svg\"");
    }

    @Test
    void contentDispositionEncodesNonAsciiAndSupplementaryCodePointsPerRfc5987() {
        String chinese = ContentDispositions.contentDisposition("image/webp", "微信图片_2026-04-09_162004_785.webp");
        assertThat(chinese)
                .isEqualTo("inline; filename=\"_____2026-04-09_162004_785.webp\"; "
                        + "filename*=UTF-8''%E5%BE%AE%E4%BF%A1%E5%9B%BE%E7%89%87_2026-04-09_162004_785.webp");

        String forced = ContentDispositions.attachmentContentDisposition("微信图片_2026-04-09_162004_785.webp");
        assertThat(forced)
                .isEqualTo("attachment; filename=\"_____2026-04-09_162004_785.webp\"; "
                        + "filename*=UTF-8''%E5%BE%AE%E4%BF%A1%E5%9B%BE%E7%89%87_2026-04-09_162004_785.webp");

        // Emoji U+1F4C4 is a single Unicode code point (UTF-16 surrogate pair) -> single '_' in ASCII fallback.
        assertThat(ContentDispositions.contentDisposition("Application/PDF", "A 📄.pdf"))
                .isEqualTo("inline; filename=\"A _.pdf\"; filename*=UTF-8''A%20%F0%9F%93%84.pdf");

        assertThat(ContentDispositions.attachmentContentDisposition("photo.jpg"))
                .isEqualTo("attachment; filename=\"photo.jpg\"");
    }

    @Test
    void rfc5987EncodePreservesAttrCharsAndPercentEncodesOthers() {
        assertThat(ContentDispositions.rfc5987Encode("微信图片")).isEqualTo("%E5%BE%AE%E4%BF%A1%E5%9B%BE%E7%89%87");
        assertThat(ContentDispositions.rfc5987Encode("hello.txt")).isEqualTo("hello.txt");
        assertThat(ContentDispositions.rfc5987Encode("a b")).isEqualTo("a%20b");
        assertThat(ContentDispositions.rfc5987Encode("!#$&+-.^_`|~")).isEqualTo("!#$&+-.^_`|~");
    }
}
