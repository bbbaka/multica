package ai.multica.server.channels;

import ai.multica.server.channels.ChannelTextSender.DeliveryException;
import ai.multica.server.channels.ChannelTextSender.Kind;
import ai.multica.server.storage.MimeSniffer;
import ai.multica.server.workers.ReplicaJob;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;
import javax.crypto.Cipher;
import javax.crypto.spec.IvParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

@Component
final class WecomProvider implements ChannelProvider {
    private final ChannelRouter router;
    private final ProviderHttp http;
    private final JdbcClient jdbc;
    private final SignedMediaDownload downloader;
    private final Map<UUID, Link> links = new ConcurrentHashMap<>();

    private record Link(String app, ChannelSocket socket, BooleanSupplier owner, WecomStreams streams) {}

    WecomProvider(ChannelRouter router, ProviderHttp http, JdbcClient jdbc) {
        this.router = router;
        this.http = http;
        this.jdbc = jdbc;
        downloader = new SignedMediaDownload(false, http.env.getProperty("MULTICA_WECOM_MEDIA_ALLOW_CIDRS", ""));
    }

    @Override public String platform() { return "wecom"; }

    java.util.Set<UUID> ownedInstallations() {
        return links.keySet().stream().filter(this::ownsConnection).collect(java.util.stream.Collectors.toUnmodifiableSet());
    }

    boolean ownsConnection(UUID id) {
        Link link = links.get(id);
        return link != null && link.owner().getAsBoolean();
    }

    @Override
    public void connect(Installation row, BooleanSupplier owner) throws Exception {
        String endpoint = ChannelCryptoSupport.propOrDefault(http.env, "MULTICA_WECOM_WS_URL", "wss://openws.work.weixin.qq.com");
        try (ChannelSocket socket = new ChannelSocket(endpoint)) {
            socket.wecom("aibot_subscribe", Map.of("bot_id", row.app(), "secret", http.open(row, "secret_encrypted")));
            Link link = new Link(row.app(), socket, owner, new WecomStreams(jdbc, row.id(), socket, owner));
            links.put(row.id(), link);
            try {
                Instant heartbeat = Instant.now().plusSeconds(30);
                while (owner.getAsBoolean()) {
                    var bytes = socket.read(Duration.between(Instant.now(), heartbeat));
                    if (!owner.getAsBoolean()) return;
                    if (!heartbeat.isAfter(Instant.now())) {
                        socket.wecom("ping", Map.of());
                        heartbeat = Instant.now().plusSeconds(30);
                    }
                    if (bytes == null) continue;
                    var frame = ChannelCryptoSupport.JSON.readTree(bytes);
                    JsonNode body = frame.path("body");
                    switch (frame.path("cmd").asText("")) {
                        case "aibot_msg_callback" -> dispatch(row, body, frame.at("/headers/req_id").asText(""), link);
                        case "ping" -> socket.write(Map.of("cmd", "pong", "headers", frame.path("headers")));
                        case "aibot_event_callback" -> {
                            if ("disconnected_event".equals(body.at("/event/eventtype").asText())) return;
                        }
                    }
                }
            } finally {
                links.remove(row.id(), link);
            }
        }
    }

    private void dispatch(Installation row, JsonNode body, String request, Link link)
            throws DeliveryException, InterruptedException {
        if (!row.app().equals(body.path("aibotid").asText())) return;
        String sender = body.at("/from/userid").asText("");
        boolean group = "group".equals(body.path("chattype").asText(""));
        String chat = body.path("chatid").asText("");
        if (!group && chat.isBlank()) chat = sender;
        String id = body.path("msgid").asText("");
        List<String> words = new ArrayList<>();
        List<String> command = new ArrayList<>();
        List<Attachment> attachments = new ArrayList<>();
        Iterable<JsonNode> parts = "mixed".equals(body.path("msgtype").asText())
                ? body.at("/mixed/msg_item") : List.of(body);
        for (var part : parts) {
            String kind = part.path("msgtype").asText("");
            String text = switch (kind) {
                case "text" -> part.at("/text/content").asText("");
                case "voice" -> part.at("/voice/content").asText("");
                case "image", "file", "video" -> {
                    String marker = "[" + Character.toUpperCase(kind.charAt(0)) + kind.substring(1) + "]";
                    String url = part.path(kind).path("url").asText("");
                    String key = part.path(kind).path("aeskey").asText("");
                    int position = attachments.size() + 1;
                    if (!url.isBlank() && !key.isBlank() && position <= 32) {
                        attachments.add(new Attachment(marker, () -> download(url, key, "wecom-" + kind + "-" + position)));
                    }
                    yield marker;
                }
                default -> "";
            };
            if (!text.isBlank()) words.add(text);
            if ("text".equals(kind) && !text.isBlank()) command.add(text);
        }
        String text = String.join("\n", words).strip();
        String control = String.join("\n", command).strip();
        if (group) {
            String bot = row.config().path("bot_display_name").asText("");
            text = stripMention(text, bot);
            control = stripMention(control, bot);
        }
        String quote = body.at("/quote/text/content").asText("");
        String full = quote.isEmpty() ? text : "[Quote] " + quote + "\n" + text;
        var target = new Target(chat, "", id, sender, group);
        var outcome = router.receive(row, new Inbound(target, full, control, true, attachments));
        if (!outcome.reply().isBlank()) send(row, target, outcome.reply(), "");
        else if (!request.isBlank() && outcome.message() != null && outcome.issue() == null) {
            link.streams().open(request, chat, outcome.session(), outcome.message());
        }
    }

    String sendTask(Installation row, Target target, UUID task, String body) throws DeliveryException, InterruptedException {
        var link = links.get(row.id());
        if (link == null || !link.app().equals(row.app()) || !link.owner().getAsBoolean()) throw new DeliveryException(Kind.NOT_OWNER);
        String message = link.streams().finish(task, target.chat(), body);
        return message == null ? send(row, target, body, "") : message;
    }

    @Bean
    ReplicaJob wecomStreamCleanup() {
        return new ReplicaJob("wecom-stream-cleanup", Duration.ofSeconds(5), Duration.ofSeconds(5), Duration.ofSeconds(20), () -> {
            for (var link : links.values()) if (link.owner().getAsBoolean()) link.streams().sweep();
        });
    }

    private static String stripMention(String text, String bot) {
        return !bot.isBlank() && text.startsWith("@" + bot)
                ? text.substring(bot.length() + 1).stripLeading() : text.replaceFirst("^@\\S+\\s+", "");
    }

    private Download download(String url, String key, String fallback) throws IOException {
        var media = downloader.fetch(url, (100 << 20) + 32);
        byte[] plain = decrypt(key, media.bytes());
        String name = media.name().isBlank() ? fallback : media.name();
        return new Download(name, MimeSniffer.detectContentType(plain, name), plain);
    }

    static byte[] decrypt(String encoded, byte[] bytes) throws IOException {
        try {
            byte[] key = Base64.getDecoder().decode(encoded.strip().replace('-', '+').replace('_', '/'));
            if (key.length != 32 || bytes.length == 0 || bytes.length % 16 != 0) throw new IOException("Invalid WeCom media");
            Cipher cipher = Cipher.getInstance("AES/CBC/NoPadding");
            cipher.init(Cipher.DECRYPT_MODE, new SecretKeySpec(key, "AES"), new IvParameterSpec(key, 0, 16));
            byte[] plain = cipher.doFinal(bytes);
            // WeCom pads to 32 bytes rather than the AES block size.
            int padding = plain[plain.length - 1] & 0xff;
            if (padding < 1 || padding > 32 || padding >= plain.length) throw new IOException("Invalid WeCom media");
            for (int i = plain.length - padding; i < plain.length; i++) {
                if (plain[i] != padding) throw new IOException("Invalid WeCom media");
            }
            return Arrays.copyOf(plain, plain.length - padding);
        } catch (GeneralSecurityException | IllegalArgumentException ignored) {
            throw new IOException("Invalid WeCom media");
        }
    }

    @Override
    public String send(Installation row, Target target, String body, String placeholder)
            throws DeliveryException, InterruptedException {
        if (!placeholder.isBlank()) throw new DeliveryException(Kind.REJECTED);
        var link = links.get(row.id());
        if (link == null || !link.app().equals(row.app()) || !link.owner().getAsBoolean()) {
            throw new DeliveryException(Kind.NOT_OWNER);
        }
        return link.socket().wecom("aibot_send_msg", Map.of("chatid", target.chat(), "chat_type", target.group() ? 2 : 1,
                "msgtype", "markdown", "markdown", Map.of("content", body)));
    }

    @Override
    public String sendAttachment(Installation row, Target target, UUID attachment, String filename, String type)
            throws DeliveryException, InterruptedException {
        Link link = links.get(row.id());
        if (link == null || !link.app().equals(row.app()) || !link.owner().getAsBoolean()) throw new DeliveryException(Kind.NOT_OWNER);
        byte[] data = http.attachment(row, attachment, 20 << 20);
        int size = 512 << 10, count = (data.length + size - 1) / size;
        String name = ProviderHttp.name(filename);
        String mime = ProviderHttp.mime(type);
        String kind = switch (mime) {
            case "image/jpeg", "image/png" -> data.length <= 10 << 20 ? "image" : "file";
            case "video/mp4" -> data.length <= 10 << 20 ? "video" : "file";
            case "audio/amr" -> data.length <= 2 << 20 ? "voice" : "file";
            default -> "file";
        };
        String upload = link.socket().wecom("aibot_upload_media_init", Map.of(
                "type", kind, "filename", name, "total_size", data.length, "total_chunks", count));
        if (upload.isBlank()) throw new DeliveryException(Kind.REJECTED);
        for (int n = 0; n < count; n++) {
            if (!link.owner().getAsBoolean()) throw new DeliveryException(Kind.NOT_OWNER);
            byte[] chunk = java.util.Arrays.copyOfRange(data, n * size, Math.min(data.length, (n + 1) * size));
            link.socket().wecom("aibot_upload_media_chunk", Map.of("upload_id", upload,
                    "chunk_index", n, "base64_data", java.util.Base64.getEncoder().encodeToString(chunk)));
        }
        String media = link.socket().wecom("aibot_upload_media_finish", Map.of("upload_id", upload));
        if (media.isBlank()) throw new DeliveryException(Kind.REJECTED);
        if (!link.owner().getAsBoolean()) throw new DeliveryException(Kind.NOT_OWNER);
        return link.socket().wecom("aibot_send_msg", Map.of("chatid", target.chat(), "chat_type", target.group() ? 2 : 1,
                "msgtype", kind, kind, Map.of("media_id", media)));
    }
}
