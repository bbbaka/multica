package ai.multica.server.apps;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;
import java.util.Locale;
import java.util.Set;

final class AppPolicy {
    static final List<String> CLASSES = List.of("read", "write", "send", "delete", "share");
    static final Set<String> POLICIES = Set.of("allow", "confirm", "block");
    private static final Set<String> READ = Set.of(
            "GET", "GETS", "LIST", "LISTS", "FETCH", "FETCHES", "SEARCH", "SEARCHES", "FIND", "FINDS",
            "READ", "READS", "RETRIEVE", "RETRIEVES", "QUERY", "QUERIES", "DOWNLOAD", "VIEW", "CHECK",
            "COUNT", "DESCRIBE", "LOOKUP", "LOAD", "EXPORT", "SHOW", "BROWSE", "PREVIEW", "LOOK");
    private static final Set<String> WRITE = Set.of(
            "CREATE", "CREATES", "UPDATE", "UPDATES", "ADD", "ADDS", "INSERT", "SET", "EDIT", "MODIFY",
            "PATCH", "PUT", "APPEND", "UPSERT", "MOVE", "RENAME", "UPLOAD", "DUPLICATE", "COPY", "MARK",
            "STAR", "UNSTAR", "LABEL", "MERGE", "ASSIGN", "UNASSIGN", "CLOSE", "REOPEN", "ENABLE", "DISABLE",
            "START", "STOP", "RUN", "EXECUTE", "TRIGGER", "REPLACE", "RESTORE", "IMPORT", "CONVERT",
            "APPLY", "PIN", "UNPIN", "REACT", "LIKE", "COMPLETE", "RESOLVE", "APPROVE", "TAG", "MAKE",
            "SCHEDULE", "SAVE", "WRITE", "CHANGE", "LINK", "UNLINK", "ATTACH", "DRAFT");
    private static final Set<String> SEND = Set.of(
            "SEND", "SENDS", "REPLY", "REPLIES", "FORWARD", "POST", "PUBLISH", "NOTIFY", "BROADCAST",
            "INVITE", "CALL", "SMS", "TWEET", "RESPOND", "SUBMIT", "EMAIL", "MESSAGE");
    private static final Set<String> DELETE = Set.of(
            "DELETE", "DELETES", "REMOVE", "REMOVES", "TRASH", "PURGE", "DESTROY", "ERASE", "CANCEL",
            "REVOKE", "UNSUBSCRIBE", "ARCHIVE", "CLEAR", "EMPTY", "DROP", "WIPE", "KICK", "BAN");
    private static final Set<String> SHARE = Set.of(
            "SHARE", "SHARES", "GRANT", "UNSHARE", "TRANSFER");
    private static final Set<String> SHARE_NOUNS = Set.of(
            "SHARING", "PERMISSION", "PERMISSIONS", "ACL", "COLLABORATOR", "COLLABORATORS", "MEMBER",
            "MEMBERS", "ACCESS", "OWNER", "OWNERSHIP", "PUBLIC", "ADMIN", "ADMINS", "ROLE", "ROLES",
            "PRIVILEGE", "PRIVILEGES", "VISIBILITY");
    private static final Set<String> DELETE_NOUNS = Set.of(
            "TRASH", "BIN");
    private static final Set<String> SEND_OBJECTS = Set.of(
            "MESSAGE", "MESSAGES", "EMAIL", "EMAILS", "MAIL", "EVENT", "EVENTS", "INVITATION", "INVITATIONS",
            "INVITE", "INVITES", "MEETING", "MEETINGS", "REPLY", "DM");
    private static final Set<String> FILLER_WORDS = Set.of(
            "A", "AN", "THE", "NEW");
    private static final Set<String> RECIPIENT_ARGS = Set.of(
            "to", "cc", "bcc", "recipient", "recipients", "recipient_email", "recipient_emails", "attendees",
            "invitees", "guests", "participants", "required_attendees", "optional_attendees");
    private static final Set<String> NOTIFY_ARGS = Set.of(
            "send_updates", "send_notifications", "send_invitations", "notify", "notify_users", "send_notification_email");
    private static final Set<String> DELETE_ARGS = Set.of(
            "archived", "archive", "is_archived", "in_trash", "trashed", "deleted", "is_deleted");

    private AppPolicy() {}

    static String normalize(String value) {
        return value == null ? "" : value.strip().toLowerCase(Locale.ROOT);
    }

    static String recommendedScope(String slug) {
        return switch (slug) {
            case "gmail", "googlecalendar", "outlook", "slack", "mobbin", "feishu" -> "personal";
            case "notion", "googledrive", "googledocs", "googlesheets", "confluence", "linear",
                    "jira", "asana", "figma" -> "";
            case "sentry", "posthog", "hubspot", "zendesk", "intercom", "stripe", "airtable" -> "team";
            default -> null;
        };
    }

    static String classify(String slug, String tool, List<String> tags) {
        String upper = tool.strip().toUpperCase(Locale.ROOT);
        if (slug.equals("googlecalendar")) {
            switch (upper) {
                case "GOOGLECALENDAR_CREATE_EVENT", "GOOGLECALENDAR_UPDATE_EVENT",
                        "GOOGLECALENDAR_PATCH_EVENT", "GOOGLECALENDAR_QUICK_ADD" -> { return "send"; }
                case "GOOGLECALENDAR_FIND_FREE_SLOTS" -> { return "read"; }
            }
        }
        String prefix = slug.toUpperCase(Locale.ROOT) + "_";
        var words = List.of((upper.startsWith(prefix) ? upper.substring(prefix.length()) : upper).split("_"));
        for (int i = 0; i < words.size(); i++) {
            String word = words.get(i);
            if (READ.contains(word)) return "read";
            if (SEND.contains(word)) return "send";
            if (DELETE.contains(word)) return "delete";
            if (SHARE.contains(word)) return "share";
            if (WRITE.contains(word)) {
                for (String noun : words) {
                    if (SHARE_NOUNS.contains(noun)) return "share";
                    if (DELETE_NOUNS.contains(noun)) return "delete";
                }
                if (!draft(words)) {
                    for (String noun : words.subList(i + 1, words.size())) {
                        if (FILLER_WORDS.contains(noun)) continue;
                        if (SEND_OBJECTS.contains(noun)) return "send";
                        break;
                    }
                }
                return "write";
            }
        }
        for (String tag : tags) {
            if ("destructivehint".equals(normalize(tag))) return "delete";
            if ("readonlyhint".equals(normalize(tag))) return "read";
        }
        return "send";
    }

    static String refine(String action, String tool, JsonNode args) {
        if (!action.equals("write") || args == null || !args.isObject()) return action;
        boolean send = false;
        for (var item : args.properties()) {
            String key = normalize(item.getKey());
            JsonNode value = item.getValue();
            if (DELETE_ARGS.contains(key) && truthy(value)) return "delete";
            if (RECIPIENT_ARGS.contains(key) && !value.isNull()
                    && (value.isContainerNode() ? !value.isEmpty() : !value.asText().isBlank())) send = true;
            if (NOTIFY_ARGS.contains(key) && truthy(value)) send = true;
        }
        return send && !draft(List.of(tool.toUpperCase(Locale.ROOT).split("_"))) ? "send" : action;
    }

    private static boolean draft(List<String> words) {
        return words.contains("DRAFT") || words.contains("DRAFTS");
    }

    private static boolean truthy(JsonNode value) {
        if (value.isBoolean()) return value.booleanValue();
        if (value.isNumber()) return value.asDouble() != 0;
        return value.isTextual() && !Set.of("", "none", "false", "no", "0").contains(normalize(value.asText()));
    }
}
