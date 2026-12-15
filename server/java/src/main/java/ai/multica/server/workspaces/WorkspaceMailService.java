package ai.multica.server.workspaces;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import jakarta.mail.AuthenticationFailedException;
import jakarta.mail.Message;
import jakarta.mail.MessagingException;
import jakarta.mail.Session;
import jakarta.mail.internet.InternetAddress;
import jakarta.mail.internet.MimeMessage;
import java.io.IOException;
import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.function.BiConsumer;
import org.eclipse.angus.mail.smtp.SMTPTransport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Service;

/**
 * Outbound HTML email delivery for workspace invitations and account deletion flows, supporting
 * SMTP relays, Resend HTTP API, and self-hosted dev-mode fallback when no transport is configured.
 */
@Service
class WorkspaceMailService implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(WorkspaceMailService.class);
    private static final int MAX_SUBJECT_RUNES = 60;

    static final class DeliveryException extends RuntimeException {
        DeliveryException(String message) {
            super(message, null, false, false);
        }
    }

    private final String host;
    private final String port;
    private final String sender;
    private final String username;
    private final String password;
    private final Properties smtp = new Properties();
    private final String apiKey;
    private final String baseUrl;
    private final String frontendOrigin;
    private final HttpClient resend;
    private final ObjectMapper json;

    private volatile BiConsumer<String, String> deletionCodeListener;

    WorkspaceMailService(Environment env, ObjectMapper json) {
        this.json = json;
        this.host = env.getProperty("SMTP_HOST", "").strip();
        String smtpPort = env.getProperty("SMTP_PORT", "").strip();
        this.port = smtpPort.isEmpty() ? "25" : smtpPort;
        this.username = env.getProperty("SMTP_USERNAME", "");
        this.password = env.getProperty("SMTP_PASSWORD", "");
        String smtpSender = env.getProperty("SMTP_FROM_EMAIL", "").strip();
        String from = env.getProperty("RESEND_FROM_EMAIL", "").strip();
        if (!host.isEmpty()) {
            this.sender = smtpSender.isEmpty() ? from : smtpSender;
            configureRelay(env);
        } else {
            this.sender = from.isEmpty() ? "noreply@multica.ai" : from;
        }
        this.apiKey = env.getProperty("RESEND_API_KEY", "");
        String api = env.getProperty("RESEND_BASE_URL", "").strip();
        this.baseUrl = api.isEmpty() ? "https://api.resend.com/" : (api.endsWith("/") ? api : api + "/");
        String origin = env.getProperty("FRONTEND_ORIGIN", "").strip();
        this.frontendOrigin = origin.isEmpty()
                ? "https://multica.ai"
                : (origin.endsWith("/") ? origin.substring(0, origin.length() - 1) : origin);
        this.resend = host.isEmpty() && !apiKey.isEmpty()
                ? HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build()
                : null;
    }

    @Override
    @PreDestroy
    public void close() {
        if (resend != null) {
            resend.close();
        }
    }

    void setDeletionCodeListener(BiConsumer<String, String> listener) {
        this.deletionCodeListener = listener;
    }

    boolean configured() {
        return !host.isEmpty() || resend != null;
    }

    void sendAccountDeletionCode(String toEmail, String code) {
        BiConsumer<String, String> listener = this.deletionCodeListener;
        if (listener != null) {
            listener.accept(toEmail, code);
            return;
        }
        String html = """
                <div style="font-family: sans-serif; max-width: 440px; margin: 0 auto;">
                    <h2>Confirm account deletion</h2>
                    <p>Enter this verification code to permanently delete your Multica account:</p>
                    <p style="font-size: 32px; font-weight: bold; letter-spacing: 8px; margin: 24px 0;">%s</p>
                    <p>This code expires in 10 minutes.</p>
                    <p style="color: #666; font-size: 14px;">If you didn't request account deletion, secure your session and ignore this email.</p>
                </div>""".formatted(escapeHtml(code));
        if (!configured()) {
            LOG.info("[DEV] Account deletion verification code generated for {}", toEmail);
            return;
        }
        deliver(toEmail, "Your Multica account deletion code", html);
    }

    void sendAccountDeletedBestEffort(String toEmail) {
        if (toEmail == null || toEmail.isBlank()) {
            return;
        }
        Thread.ofVirtual().name("mail-account-deleted").start(() -> {
            try {
                if (!configured()) {
                    LOG.info("[DEV] Account deleted confirmation for {}", toEmail);
                    return;
                }
                String html = """
                        <div style="font-family: sans-serif; max-width: 440px; margin: 0 auto;">
                            <h2>Your Multica account was deleted</h2>
                            <p>Your Multica account and personal credentials have been deleted.</p>
                        </div>""";
                deliver(toEmail, "Your Multica account was deleted", html);
            } catch (Exception e) {
                LOG.warn("Failed to send account deletion confirmation email");
            }
        });
    }

    void sendInvitationAsync(String toEmail, String inviterName, String workspaceName, UUID invitationId) {
        if (toEmail == null || toEmail.isBlank() || invitationId == null) {
            return;
        }
        Thread.ofVirtual().name("mail-invitation").start(() -> {
            try {
                String inviteUrl = frontendOrigin + "/invite/" + invitationId;
                if (!configured()) {
                    LOG.info("[DEV] Invitation email queued for {} -> {}", toEmail, inviteUrl);
                    return;
                }
                String safeInviter = escapeHtml(inviterName);
                String safeWorkspace = escapeHtml(workspaceName);
                String subject = sanitizeSubjectField(inviterName)
                        + " invited you to "
                        + sanitizeSubjectField(workspaceName)
                        + " on Multica";
                String html = """
                        <div style="font-family: sans-serif; max-width: 480px; margin: 0 auto;">
                            <h2>You're invited to join %s</h2>
                            <p><strong>%s</strong> invited you to collaborate in the <strong>%s</strong> workspace on Multica.</p>
                            <p style="margin: 24px 0;">
                                <a href="%s" style="display: inline-block; padding: 12px 24px; background: #000; color: #fff; text-decoration: none; border-radius: 6px; font-weight: 500;">Accept invitation</a>
                            </p>
                            <p style="color: #666; font-size: 14px;">You'll need to sign in to accept or decline the invitation.</p>
                        </div>""".formatted(safeWorkspace, safeInviter, safeWorkspace, escapeHtml(inviteUrl));
                deliver(toEmail, subject, html);
            } catch (Exception e) {
                LOG.warn("Failed to send workspace invitation email");
            }
        });
    }

    private void deliver(String email, String subject, String html) {
        if (sender.isEmpty()
                || email.contains("\r")
                || email.contains("\n")
                || sender.contains("\r")
                || sender.contains("\n")) {
            throw new DeliveryException("failed to send email");
        }
        try {
            if (!host.isEmpty()) {
                deliverSmtp(email, subject, html, false);
            } else {
                deliverResend(email, subject, html);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new DeliveryException("failed to send email");
        } catch (IOException | MessagingException | RuntimeException e) {
            throw new DeliveryException("failed to send email");
        }
    }

    private void configureRelay(Environment env) {
        String ehlo = env.getProperty("SMTP_EHLO_NAME", "").strip();
        if (ehlo.isEmpty()) {
            try {
                ehlo = InetAddress.getLocalHost().getHostName();
            } catch (UnknownHostException e) {
                ehlo = "localhost";
            }
        }
        String tlsMode = env.getProperty("SMTP_TLS", "").strip().toLowerCase(Locale.ROOT);
        boolean implicit = tlsMode.isEmpty() ? "465".equals(port) : Set.of("implicit", "ssl", "smtps").contains(tlsMode);
        boolean insecure = "true".equals(env.getProperty("SMTP_TLS_INSECURE"));
        boolean local = Set.of("localhost", "127.0.0.1", "::1").contains(host);
        smtp.setProperty("mail.smtp.localhost", ehlo);
        smtp.setProperty("mail.smtp.connectiontimeout", "10000");
        smtp.setProperty("mail.smtp.timeout", "30000");
        smtp.setProperty("mail.smtp.writetimeout", "30000");
        smtp.setProperty("mail.smtp.auth", Boolean.toString(!username.isEmpty()));
        smtp.setProperty("mail.smtp.sasl.authorizationid", "");
        smtp.setProperty("mail.smtp.ssl.enable", Boolean.toString(implicit));
        smtp.setProperty("mail.smtp.ssl.checkserveridentity", Boolean.toString(!insecure));
        if (insecure) {
            smtp.setProperty("mail.smtp.ssl.trust", "*");
        }
        smtp.setProperty("mail.smtp.starttls.enable", Boolean.toString(!implicit));
        smtp.setProperty("mail.smtp.starttls.required", Boolean.toString(!implicit && !local && !username.isEmpty()));
    }

    private void deliverSmtp(String email, String subject, String body, boolean loginOnly) throws MessagingException {
        Properties config = new Properties();
        config.putAll(smtp);
        config.setProperty("mail.smtp.auth.mechanisms", loginOnly ? "LOGIN" : "PLAIN LOGIN");
        Session session = Session.getInstance(config);
        try (SMTPTransport relay = (SMTPTransport) session.getTransport("smtp")) {
            if (username.isEmpty()) {
                relay.connect(host, Integer.parseInt(port), null, null);
            } else {
                try {
                    relay.connect(host, Integer.parseInt(port), username, password);
                } catch (AuthenticationFailedException e) {
                    String auth = relay.getExtensionParameter("AUTH");
                    String response = String.valueOf(e.getMessage()).toLowerCase(Locale.ROOT);
                    if (!loginOnly
                            && auth != null
                            && auth.toUpperCase(Locale.ROOT).contains("LOGIN")
                            && (response.contains("504 5.7.4") || response.contains("unrecognized authentication type"))) {
                        deliverSmtp(email, subject, body, true);
                        return;
                    }
                    throw e;
                }
            }
            MimeMessage message = new MimeMessage(session);
            message.setFrom(new InternetAddress(sender, true));
            message.setRecipient(Message.RecipientType.TO, new InternetAddress(email, true));
            message.setSubject(subject, "UTF-8");
            message.setContent(body, "text/html; charset=UTF-8");
            message.setHeader("Content-Transfer-Encoding", relay.supportsExtension("8BITMIME") ? "8bit" : "quoted-printable");
            message.saveChanges();
            message.setHeader("Message-ID", "<" + UUID.randomUUID() + "@" + host + ">");
            relay.sendMessage(message, message.getAllRecipients());
        }
    }

    private void deliverResend(String email, String subject, String body) throws IOException, InterruptedException {
        Map<String, Object> payload = Map.of("from", sender, "to", List.of(email), "subject", subject, "html", body);
        HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl).resolve("emails"))
                .header("Authorization", "Bearer " + apiKey)
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .timeout(Duration.ofSeconds(30))
                .POST(HttpRequest.BodyPublishers.ofByteArray(json.writeValueAsBytes(payload)))
                .build();
        HttpResponse<byte[]> response = resend.send(request, HttpResponse.BodyHandlers.ofByteArray());
        if (response.statusCode() < 200
                || response.statusCode() >= 300
                || (response.statusCode() != 204 && !json.readTree(response.body()).isObject())) {
            throw new DeliveryException("failed to send email");
        }
    }

    static String sanitizeSubjectField(String raw) {
        if (raw == null || raw.isEmpty()) {
            return "";
        }
        StringBuilder sb = new StringBuilder(raw.length());
        raw.codePoints().forEach(cp -> {
            if (!Character.isISOControl(cp)) {
                sb.appendCodePoint(cp);
            }
        });
        String cleaned = sb.toString();
        int count = cleaned.codePointCount(0, cleaned.length());
        if (count <= MAX_SUBJECT_RUNES) {
            return cleaned;
        }
        int endIndex = cleaned.offsetByCodePoints(0, MAX_SUBJECT_RUNES - 1);
        return cleaned.substring(0, endIndex) + "…";
    }

    private static String escapeHtml(String s) {
        if (s == null || s.isEmpty()) {
            return "";
        }
        return s.replace("&", "&amp;")
                .replace("<", "&lt;")
                .replace(">", "&gt;")
                .replace("\"", "&quot;")
                .replace("'", "&#39;");
    }
}
