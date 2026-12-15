package ai.multica.server.channels;

import ai.multica.server.channels.ChannelTextSender.DeliveryException;
import ai.multica.server.channels.ChannelTextSender.Kind;
import ai.multica.server.reads.SqlcQueries;
import ai.multica.server.workers.ReplicaJob;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import javax.crypto.Cipher;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

@Component
final class WeixinProvider implements ChannelProvider {
    private final JdbcClient jdbc;
    private final ChannelRouter router;
    private final ProviderHttp http;

    WeixinProvider(JdbcClient jdbc, ChannelRouter router, ProviderHttp http) {
        this.jdbc = jdbc;
        this.router = router;
        this.http = http;
    }

    @Override public String platform() { return "weixin"; }

    @Bean
    ReplicaJob weixinStateCleanup(Environment environment) {
        boolean configured = ChannelCryptoSupport.SecretBox.fromEnv(environment, "MULTICA_WEIXIN_SECRET_KEY") != null;
        String purge = SqlcQueries.load("weixin.sql").statement("PurgeWeixinState");
        return new ReplicaJob("weixin-state", Duration.ZERO, Duration.ofMinutes(15), Duration.ofMinutes(1), () -> {
            if (configured) jdbc.sql(purge).update();
        });
    }

    private JsonNode request(Installation row, String method, Map<String, Object> payload)
            throws DeliveryException, InterruptedException {
        String base = ChannelBindingAndPlatformService.weixinBase(row.config().path("base_url").asText("https://ilinkai.weixin.qq.com"));
        String url = http.base("WEIXIN_API", base) + "/ilink/bot/" + method;
        String uin = Long.toString(Long.parseLong(ChannelCryptoSupport.randomHex(4), 16));
        var headers = Map.of("Authorization", "Bearer " + http.open(row, "bot_token_encrypted"),
                "AuthorizationType", "ilink_bot_token",
                "X-WECHAT-UIN", Base64.getEncoder().encodeToString(uin.getBytes(StandardCharsets.UTF_8)),
                "iLink-App-Id", "bot", "iLink-App-ClientVersion", Integer.toString(2 << 16 | 4 << 8 | 10));
        var data = new HashMap<>(payload);
        data.put("base_info", Map.of("channel_version", "2.4.10", "bot_agent", "Multica"));
        JsonNode response = http.post(url, headers, data, "getupdates".equals(method) ? Duration.ofSeconds(40) : ProviderHttp.REQUEST);
        if (response.path("ret").asInt() == -14 || response.path("errcode").asInt() == -14) {
            jdbc.sql("""
                    UPDATE channel_installation SET status='revoked',updated_at=now(),
                        config=jsonb_set(config,'{authorization_expired}','true')
                    WHERE id=? AND channel_type='weixin' AND status='active' AND config=?::jsonb
                    """).params(row.id(), row.config().toString()).update();
        }
        if (response.path("ret").asInt() != 0 || response.path("errcode").asInt() != 0) {
            throw new DeliveryException(Kind.REJECTED);
        }
        return response;
    }

    @Override
    public void connect(Installation row, BooleanSupplier owner) throws Exception {
        String cursor = jdbc.sql("SELECT get_updates_buf FROM weixin_account_state WHERE installation_id=? AND bot_id=?")
                .params(row.id(), row.app()).query(String.class).single();
        try {
            request(row, "msg/notifystart", Map.of());
        } catch (DeliveryException ignored) {
            // Presence announcements are optional.
        }
        while (owner.getAsBoolean()) {
            String updated = poll(row, cursor, owner);
            if (updated.equals(cursor)) Thread.sleep(250);
            cursor = updated;
        }
    }

    String poll(Installation row, String cursor, BooleanSupplier owner) throws InterruptedException, DeliveryException {
        JsonNode data = request(row, "getupdates", Map.of("get_updates_buf", cursor));
        if (!data.has("ret") && !data.path("msgs").isArray() && data.path("get_updates_buf").asText("").isEmpty()) {
            throw new DeliveryException(Kind.UNKNOWN);
        }
        String user = row.config().path("user_id").asText("");
        for (JsonNode message : data.path("msgs")) {
            if (!owner.getAsBoolean()) return cursor;
            String from = message.path("from_user_id").asText("");
            String to = message.path("to_user_id").asText("");
            String id = message.path("message_id").asText("");
            if (message.path("message_state").asInt(2) != 2 || message.path("message_type").asInt() != 1
                    || id.isEmpty() || from.isEmpty() || !user.equals(from) || !to.isEmpty() && !row.app().equals(to)
                    || !message.path("group_id").asText("").isEmpty()) continue;
            List<String> texts = new ArrayList<>(), commands = new ArrayList<>();
            List<Attachment> attachments = new ArrayList<>();
            for (var item : message.path("item_list")) {
                String text = switch (item.path("type").asInt()) {
                    case 1 -> item.at("/text_item/text").asText("");
                    case 2 -> addMedia(attachments, item.path("image_item"), "image.jpg", "[Image]");
                    case 3 -> item.at("/voice_item/text").asText("").isEmpty()
                            ? addMedia(attachments, item.path("voice_item"), "audio.silk", "[Audio]") : item.at("/voice_item/text").asText();
                    case 4 -> addMedia(attachments, item.path("file_item"), "file", "[File]");
                    case 5 -> addMedia(attachments, item.path("video_item"), "video.mp4", "[Video]");
                    default -> "";
                };
                if (text.isEmpty()) continue;
                texts.add(text);
                if (item.path("type").asInt() == 1) commands.add(text);
            }
            if (texts.isEmpty()) continue;
            String context = message.path("context_token").asText("");
            if (!context.isBlank()) {
                long stamp = message.path("create_time_ms").asLong();
                jdbc.sql("""
                        UPDATE weixin_account_state SET context_token_encrypted=?,context_time_ms=?,updated_at=now()
                        WHERE installation_id=? AND bot_id=? AND user_id=? AND context_time_ms<=?
                        """).params(row.box(http.env).seal(context.getBytes(StandardCharsets.UTF_8)), stamp,
                        row.id(), row.app(), user, stamp).update();
            }
            var target = new Target(user, "", id, from, false);
            var result = router.receive(row, new Inbound(target, String.join("\n", texts),
                    String.join("\n", commands), true, attachments));
            if (!result.reply().isBlank()) send(row, target, result.reply(), "");
        }
        String next = data.path("get_updates_buf").asText("");
        if (!owner.getAsBoolean() || next.isEmpty() || next.equals(cursor)) return cursor;
        int count = jdbc.sql("""
                UPDATE weixin_account_state SET get_updates_buf=?,updated_at=now()
                WHERE installation_id=? AND bot_id=? AND user_id=? AND get_updates_buf=?
                """).params(next, row.id(), row.app(), user, cursor).update();
        if (count != 1) throw new DeliveryException(Kind.NOT_OWNER);
        return next;
    }

    private String addMedia(List<Attachment> list, JsonNode item, String name, String placeholder) {
        if (!item.isObject()) return "";
        list.add(new Attachment(item.path("file_name").asText(name), "application/octet-stream", placeholder, () -> {
            try {
                var media = item.path("media");
                String raw = item.path("aeskey").asText("");
                byte[] key = raw.isEmpty() ? Base64.getDecoder().decode(media.path("aes_key").asText("")) : HexFormat.of().parseHex(raw);
                if (key.length == 32) key = HexFormat.of().parseHex(new String(key, StandardCharsets.US_ASCII));
                if (key.length != 16) throw new IOException("Invalid media key");
                String url = media.path("full_url").asText("");
                if (url.isBlank()) {
                    String query = media.path("encrypt_query_param").asText("");
                    if (query.isBlank()) throw new IOException("Missing media reference");
                    url = "https://novac2c.cdn.weixin.qq.com/c2c/download?encrypted_query_param="
                            + URLEncoder.encode(query, StandardCharsets.UTF_8);
                }
                if (!trustedMediaUrl(url)) throw new IOException("Invalid Weixin media domain");
                // iLink media uses AES-128 block encryption with PKCS padding on the wire.
                var cipher = Cipher.getInstance("AES/ECB/PKCS5Padding");
                cipher.init(Cipher.DECRYPT_MODE, new SecretKeySpec(key, "AES"));
                return cipher.doFinal(http.download(url, Map.of(), 20 << 20));
            } catch (GeneralSecurityException | IllegalArgumentException invalid) {
                throw new IOException("Invalid Weixin media");
            }
        }));
        return placeholder;
    }

    @Override
    public String send(Installation row, Target target, String body, String placeholder)
            throws DeliveryException, InterruptedException {
        if (!placeholder.isBlank() || !target.chat().equals(row.config().path("user_id").asText(""))) {
            throw new DeliveryException(Kind.REJECTED);
        }
        return deliver(row, target, Map.of("type", 1, "text_item", Map.of("text", body)));
    }

    private String deliver(Installation row, Target target, Map<String, Object> part)
            throws DeliveryException, InterruptedException {
        byte[] sealed = jdbc.sql("""
                SELECT context_token_encrypted FROM weixin_account_state
                WHERE installation_id=? AND bot_id=? AND user_id=?
                """).params(row.id(), row.app(), target.chat()).query(byte[].class).optional()
                .orElseThrow(() -> new DeliveryException(Kind.REJECTED));
        if (sealed.length == 0 || row.box(http.env) == null) throw new DeliveryException(Kind.REJECTED);
        String context = new String(row.box(http.env).open(sealed), StandardCharsets.UTF_8);
        String client = UUID.randomUUID().toString();
        var message = Map.of("to_user_id", target.chat(), "context_token", context, "client_id", client,
                "message_type", 2, "message_state", 2, "item_list", List.of(part));
        var response = request(row, "sendmessage", Map.of("msg", message));
        return response.path("message_id").asText(client);
    }

    @Override
    public String sendAttachment(Installation row, Target target, UUID attachment, String filename, String type)
            throws DeliveryException, InterruptedException {
        if (!target.chat().equals(row.config().path("user_id").asText(""))) throw new DeliveryException(Kind.REJECTED);
        byte[] bytes = http.attachment(row, attachment, 20 << 20);
        int kind = switch (ProviderHttp.mime(type)) {
            case "image/jpeg", "image/png", "image/gif", "image/webp" -> 1;
            case "video/mp4" -> 2;
            default -> 3;
        };
        String fileKey = ChannelCryptoSupport.randomHex(16);
        String key = ChannelCryptoSupport.randomHex(16);
        byte[] encrypted;
        String md5;
        try {
            var cipher = Cipher.getInstance("AES/ECB/PKCS5Padding");
            cipher.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(HexFormat.of().parseHex(key), "AES"));
            encrypted = cipher.doFinal(bytes);
            md5 = HexFormat.of().formatHex(java.security.MessageDigest.getInstance("MD5").digest(bytes));
        } catch (GeneralSecurityException invalid) {
            throw new DeliveryException(Kind.REJECTED);
        }
        var data = request(row, "getuploadurl", Map.of("filekey", fileKey, "media_type", kind, "to_user_id", target.chat(),
                "rawsize", bytes.length, "rawfilemd5", md5, "filesize", encrypted.length, "no_need_thumb", true, "aeskey", key));
        String url = data.path("upload_full_url").asText("");
        if (url.isBlank()) {
            String param = data.path("upload_param").asText("");
            if (param.isBlank()) throw new DeliveryException(Kind.REJECTED);
            url = "https://novac2c.cdn.weixin.qq.com/c2c/upload?encrypted_query_param="
                    + URLEncoder.encode(param, StandardCharsets.UTF_8) + "&filekey=" + fileKey;
        }
        if (!trustedMediaUrl(url)) throw new DeliveryException(Kind.REJECTED);
        String uploaded = http.uploadWeixin(url, encrypted);
        var ref = Map.of("encrypt_query_param", uploaded, "aes_key",
                Base64.getEncoder().encodeToString(key.getBytes(StandardCharsets.US_ASCII)), "encrypt_type", 1);
        Map<String, Object> part = switch (kind) {
            case 1 -> Map.of("type", 2, "image_item", Map.of("media", ref, "mid_size", encrypted.length));
            case 2 -> Map.of("type", 5, "video_item", Map.of("media", ref, "video_size", encrypted.length));
            default -> Map.of("type", 4, "file_item", Map.of("media", ref, "file_name",
                    ProviderHttp.name(filename), "len", Integer.toString(bytes.length)));
        };
        return deliver(row, target, part);
    }

    private static boolean trustedMediaUrl(String url) {
        try {
            var uri = URI.create(url);
            return "https".equals(uri.getScheme()) && uri.getHost() != null && uri.getUserInfo() == null
                    && uri.getPort() == -1 && uri.getFragment() == null
                    && uri.getHost().toLowerCase(Locale.ROOT).endsWith(".weixin.qq.com");
        } catch (IllegalArgumentException ignored) {
            return false;
        }
    }
}
