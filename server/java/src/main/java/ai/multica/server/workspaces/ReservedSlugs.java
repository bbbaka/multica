package ai.multica.server.workspaces;

import ai.multica.server.workspaces.WorkspaceModels.HttpFailure;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.InputStream;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;
import org.springframework.core.io.ClassPathResource;

/**
 * Loads {@code reserved_slugs.json} from the classpath and validates workspace slugs and issue
 * prefixes with byte-for-byte parity against Go's {@code workspace.go}.
 */
final class ReservedSlugs {
    static final String ISSUE_PREFIX_FORMAT_ERROR = "issue prefix must be 1-10 uppercase letters or digits";

    private static final Pattern SLUG_PATTERN = Pattern.compile("^[a-z0-9]+(?:-[a-z0-9]+)*$");
    private static final Pattern ISSUE_PREFIX_PATTERN = Pattern.compile("^[A-Z0-9]{1,10}$");
    private static final Pattern NON_ALPHANUMERIC = Pattern.compile("[^a-zA-Z0-9]");
    private static final Set<String> RESERVED = loadReservedSlugs();

    private ReservedSlugs() {}

    static boolean isValidSlugFormat(String slug) {
        return slug != null && !slug.isEmpty() && SLUG_PATTERN.matcher(slug).matches();
    }

    static boolean isReserved(String slug) {
        if (slug == null) {
            return false;
        }
        return RESERVED.contains(slug.strip().toLowerCase(Locale.ROOT));
    }

    static Set<String> all() {
        return RESERVED;
    }

    static String defaultIssuePrefixFromSlug(String slug) {
        if (slug == null) {
            return "WS";
        }
        String head = NON_ALPHANUMERIC.matcher(slug).replaceAll("");
        if (head.isEmpty()) {
            return "WS";
        }
        if (head.length() > 4) {
            head = head.substring(0, 4);
        }
        return head.toUpperCase(Locale.ROOT);
    }

    /**
     * Trims and uppercases a client-supplied issue prefix. Returns {@code ""} if empty/blank (caller
     * uses default or keeps existing prefix), or throws 400 {@link HttpFailure} if invalid.
     */
    static String normalizeIssuePrefixOrThrow(String raw) {
        if (raw == null) {
            return "";
        }
        String prefix = raw.strip().toUpperCase(Locale.ROOT);
        if (prefix.isEmpty()) {
            return "";
        }
        if (!ISSUE_PREFIX_PATTERN.matcher(prefix).matches()) {
            throw HttpFailure.error(400, ISSUE_PREFIX_FORMAT_ERROR);
        }
        return prefix;
    }

    private static Set<String> loadReservedSlugs() {
        ClassPathResource resource = new ClassPathResource("reserved_slugs.json");
        ObjectMapper mapper = new ObjectMapper();
        try (InputStream in = resource.getInputStream()) {
            JsonNode root = mapper.readTree(in);
            JsonNode groups = root.path("groups");
            if (!groups.isArray() || groups.isEmpty()) {
                throw new IllegalStateException("reserved_slugs.json has no groups");
            }
            Set<String> slugs = new HashSet<>();
            for (JsonNode group : groups) {
                String label = group.path("label").asText("<unnamed>");
                JsonNode list = group.path("slugs");
                if (!list.isArray() || list.isEmpty()) {
                    throw new IllegalStateException("reserved_slugs.json group " + label + " is empty");
                }
                for (JsonNode item : list) {
                    String s = item.asText("").strip().toLowerCase(Locale.ROOT);
                    if (s.isEmpty()) {
                        throw new IllegalStateException("reserved_slugs.json contains blank slug");
                    }
                    slugs.add(s);
                }
            }
            return Set.copyOf(slugs);
        } catch (IOException e) {
            throw new IllegalStateException("Failed to load reserved_slugs.json", e);
        }
    }
}
