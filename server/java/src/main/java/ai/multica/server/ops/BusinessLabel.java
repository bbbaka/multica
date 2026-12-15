package ai.multica.server.ops;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/** Match the bounded label sets in the Go metrics package before publishing any observation. */
enum BusinessLabel {
    SOURCE("source", "other", "issue chat autopilot autopilot_issue quick_create manual api"),
    PLATFORM("platform", "unknown", "server web desktop cli daemon mobile ios"),
    PATH("path", "unknown", "full runtime_skipped cloud_waitlist skip_existing invite_accept"),
    SIGNUP_SOURCE("signup_source", "other",
            "direct google bing duckduckgo twitter linkedin facebook instagram github gitlab "
            + "hacker_news reddit youtube discord slack product_hunt medium dev_to email organic "
            + "referral partner affiliate paid"),
    RUNTIME_MODE("runtime_mode", "unknown", "local cloud"),
    PROVIDER("provider", "other",
            "antigravity claude codearts codebuddy codex copilot cursor dsh gemini grok hermes "
            + "kiro kimi reasonix dim devin mcode muse zeroclaw museapp zcode multica_agent "
            + "openclaw opencode deveco pi qoder qoderclicn qwen droid amp traecli"),
    CADENCE("cadence", "unknown", "hourly daily weekly monthly manual webhook"),
    TRIGGER_KIND("trigger_kind", "unknown", "schedule webhook manual"),
    STATUS("terminal_status", "other", "failed completed"),
    KIND("kind", "other",
            "heartbeat task_claim task_complete task_usage task_progress task_messages log"),
    FEEDBACK("kind", "other", "bug feature general praise"),
    CONTACT_SOURCE("source", "other", "page onboarding agents_page unknown"),
    WEBHOOK_PROVIDER("provider", "other", "github generic gitlab stripe"),
    DELIVERY("status", "other", "queued dispatched failed rejected ignored duplicate"),
    WEBHOOK_GATE("gate", "other", "absolute_ip bad_credential_ip worker_trigger"),
    EMAIL_ACTION("action", "other", "workspace_invitation"),
    EMAIL_GATE("gate", "other", "actor workspace recipient"),
    LOCAL_PATH("kind", "other", "file_url workdir_path"),
    CLOUD_OP("op", "other", "provision terminate status gateway billing fleet"),
    CLOUD_STATUS("status", "error", "ok 4xx 5xx timeout"),
    FAILURE("failure_reason", "agent_error.unknown", ""),
    RECOVERABLE("recoverable", "false", "true");

    private static final ObjectMapper JSON = new ObjectMapper();
    final String key;
    private final String fallback;
    private final Set<String> values;

    BusinessLabel(String key, String fallback, String values) {
        this.key = key;
        this.fallback = fallback;
        this.values = Set.of(values.split(" "));
    }

    String normalize(String raw) {
        String value = raw == null ? "" : raw.strip();
        if (this == SIGNUP_SOURCE) value = channel(value);
        value = value.toLowerCase(Locale.ROOT);
        if (this == CLOUD_STATUS && value.length() == 3) {
            value = switch (value.charAt(0)) {
                case '2' -> "ok";
                case '4' -> "4xx";
                case '5' -> "5xx";
                default -> value;
            };
        }
        return !value.isEmpty() && values.contains(value) ? value : fallback;
    }

    private static String channel(String input) {
        if (input.isEmpty()) return "direct";
        if (input.startsWith("{")) {
            try {
                var node = JSON.readTree(input);
                for (String key : List.of("utm_source", "source", "referrer", "ref")) {
                    if (node.path(key).isTextual() && !node.path(key).asText().isBlank()) {
                        input = node.path(key).asText().strip();
                        break;
                    }
                }
            } catch (IOException ignored) {
                return "other";
            }
        }
        String host = input.toLowerCase(Locale.ROOT).replaceFirst("^(?:https?:)?//", "")
                .split("[/?#]", 2)[0].replaceFirst("^www[.]", "");
        return switch (host) {
            case "google.com", "google.co.uk" -> "google";
            case "bing.com" -> "bing";
            case "duckduckgo.com" -> "duckduckgo";
            case "x", "twitter.com", "x.com", "t.co" -> "twitter";
            case "linkedin.com", "lnkd.in" -> "linkedin";
            case "facebook.com", "fb.com" -> "facebook";
            case "instagram.com" -> "instagram";
            case "github.com" -> "github";
            case "gitlab.com" -> "gitlab";
            case "hackernews", "news.ycombinator.com" -> "hacker_news";
            case "reddit.com", "old.reddit.com" -> "reddit";
            case "youtube.com", "youtu.be" -> "youtube";
            case "discord.com", "discord.gg" -> "discord";
            case "slack.com" -> "slack";
            case "producthunt", "producthunt.com" -> "product_hunt";
            case "medium.com" -> "medium";
            case "devto", "dev.to" -> "dev_to";
            case "newsletter" -> "email";
            case "ad", "ads", "cpc", "sem" -> "paid";
            default -> host;
        };
    }
}
