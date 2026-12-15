package ai.multica.server.channels;

import ai.multica.server.channels.ChannelCryptoSupport.SecretBox;
import ai.multica.server.channels.ChannelTextSender.DeliveryException;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.util.List;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import org.springframework.core.env.Environment;

/** A single provider connection belongs to one installation and runs until its lease is lost. */
interface ChannelProvider {
    record Installation(UUID id, UUID workspace, UUID agent, UUID installer, String platform, JsonNode config) {
        String app() { return config.path("app_id").asText(""); }

        SecretBox box(Environment env) {
            String key = "feishu".equals(platform) ? "LARK" : platform.toUpperCase(java.util.Locale.ROOT);
            return SecretBox.fromEnv(env, "MULTICA_" + key + "_SECRET_KEY");
        }

        @Override public String toString() { return platform + "/" + id; }
    }

    record Target(String chat, String thread, String message, String sender, boolean group) {
        String key() {
            return group && !thread.isEmpty() ? chat + ":" + thread : chat;
        }
    }

    @FunctionalInterface
    interface Downloader { byte[] fetch() throws IOException, InterruptedException; }

    record Download(String name, String type, byte[] bytes) {}

    @FunctionalInterface
    interface MediaDownload { Download fetch() throws IOException, InterruptedException; }

    record Attachment(String placeholder, MediaDownload downloader) {
        Attachment(String name, String type, String placeholder, Downloader data) {
            this(placeholder, () -> new Download(name, type, data.fetch()));
        }
    }

    record Inbound(Target target, String text, String command, boolean addressed, List<Attachment> attachments) {
        Inbound(Target target, String text, boolean addressed) {
            this(target, text, text, addressed, List.of());
        }
    }

    String platform();

    void connect(Installation installation, BooleanSupplier owner) throws Exception;

    String send(Installation installation, Target target, String body, String placeholder)
            throws DeliveryException, InterruptedException;

    default String sendAttachment(Installation installation, Target target, UUID attachmentId, String filename,
            String contentType) throws DeliveryException, InterruptedException {
        throw new DeliveryException(ChannelTextSender.Kind.REJECTED);
    }
}
