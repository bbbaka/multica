package ai.multica.server.plugins;

import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.BitSet;
import java.util.Locale;
import java.util.Map;

/**
 * Standard five-field cron parser ({@code minute hour dom month dow}) matching
 * Go's {@code robfig/cron/v3} schedule parser and {@code MinimumScheduleInterval = 5m}
 * validation across a 400-day DST-spanning window.
 */
public final class PluginCronSchedule {
    public static final Duration MINIMUM_INTERVAL = Duration.ofMinutes(5);

    private static final Map<String, Integer> MONTHS = Map.ofEntries(
            Map.entry("JAN", 1), Map.entry("FEB", 2), Map.entry("MAR", 3), Map.entry("APR", 4),
            Map.entry("MAY", 5), Map.entry("JUN", 6), Map.entry("JUL", 7), Map.entry("AUG", 8),
            Map.entry("SEP", 9), Map.entry("OCT", 10), Map.entry("NOV", 11), Map.entry("DEC", 12));

    private static final Map<String, Integer> DOW = Map.of(
            "SUN", 0, "MON", 1, "TUE", 2, "WED", 3, "THU", 4, "FRI", 5, "SAT", 6);

    private final BitSet minutes;
    private final BitSet hours;
    private final BitSet doms;
    private final BitSet months;
    private final BitSet dows;
    private final boolean domWildcard;
    private final boolean dowWildcard;

    private PluginCronSchedule(
            BitSet minutes,
            BitSet hours,
            BitSet doms,
            BitSet months,
            BitSet dows,
            boolean domWildcard,
            boolean dowWildcard) {
        this.minutes = minutes;
        this.hours = hours;
        this.doms = doms;
        this.months = months;
        this.dows = dows;
        this.domWildcard = domWildcard;
        this.dowWildcard = dowWildcard;
    }

    public static PluginCronSchedule parse(String fieldLabel, String rawCron) {
        String expression = rawCron == null ? "" : rawCron.strip();
        if (expression.isEmpty()) {
            throw new IllegalArgumentException(fieldLabel + ".cron must not be empty");
        }
        if (expression.startsWith("TZ=") || expression.startsWith("CRON_TZ=")) {
            throw new IllegalArgumentException(fieldLabel + ".cron must not contain an inline timezone");
        }
        String[] parts = expression.split("\\s+");
        if (parts.length != 5) {
            throw new IllegalArgumentException(
                    fieldLabel + ".cron must be a standard five-field cron expression: expected 5 fields, got "
                            + parts.length);
        }
        try {
            BitSet min = parseField(parts[0], 0, 59, Map.of(), false);
            BitSet hr = parseField(parts[1], 0, 23, Map.of(), false);
            boolean domStar = parts[2].startsWith("*") || parts[2].equals("?");
            BitSet dom = parseField(parts[2], 1, 31, Map.of(), false);
            BitSet mon = parseField(parts[3], 1, 12, MONTHS, false);
            boolean dowStar = parts[4].startsWith("*") || parts[4].equals("?");
            BitSet dow = parseField(parts[4], 0, 6, DOW, true);
            return new PluginCronSchedule(min, hr, dom, mon, dow, domStar, dowStar);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(
                    fieldLabel + ".cron must be a standard five-field cron expression: " + e.getMessage(), e);
        }
    }

    public static ZoneId parseTimezone(String fieldLabel, String rawTimezone) {
        String tz = rawTimezone == null ? "" : rawTimezone.strip();
        if (tz.isEmpty()) {
            throw new IllegalArgumentException(fieldLabel + ".timezone must not be empty");
        }
        if (tz.startsWith("+") || tz.startsWith("-")) {
            throw new IllegalArgumentException(fieldLabel + ".timezone is invalid: " + rawTimezone);
        }
        try {
            return ZoneId.of(rawTimezone);
        } catch (DateTimeException e) {
            throw new IllegalArgumentException(fieldLabel + ".timezone is invalid: " + e.getMessage(), e);
        }
    }

    public static void validateHookSchedule(String fieldLabel, String cron, String timezone) {
        PluginCronSchedule parsed = parse(fieldLabel, cron);
        ZoneId zone = parseTimezone(fieldLabel, timezone);

        ZonedDateTime start = ZonedDateTime.of(2024, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC).withZoneSameInstant(zone);
        ZonedDateTime end = start.plusDays(400);
        ZonedDateTime previous = parsed.next(start);
        while (previous != null && !previous.isAfter(end)) {
            ZonedDateTime next = parsed.next(previous);
            if (next == null || next.isAfter(end)) {
                break;
            }
            if (Duration.between(previous.toInstant(), next.toInstant()).compareTo(MINIMUM_INTERVAL) < 0) {
                throw new IllegalArgumentException(
                        fieldLabel + ".cron must not run more often than every five minutes");
            }
            previous = next;
        }
    }

    public static Instant nextOccurrenceAfterUtc(String cron, String timezone, Instant after) {
        PluginCronSchedule parsed = parse("schedule", cron);
        ZoneId zone = parseTimezone("schedule", timezone);
        ZonedDateTime next = parsed.next(after.atZone(zone));
        return next == null ? null : next.toInstant();
    }

    public ZonedDateTime next(ZonedDateTime after) {
        ZonedDateTime t = after.truncatedTo(ChronoUnit.MINUTES).plusMinutes(1);
        int yearLimit = t.getYear() + 5;

        while (t.getYear() <= yearLimit) {
            int month = t.getMonthValue();
            if (!months.get(month)) {
                int nextMonth = months.nextSetBit(month + 1);
                if (nextMonth < 0) {
                    int firstMonth = months.nextSetBit(1);
                    if (firstMonth < 0) {
                        return null;
                    }
                    t = t.withYear(t.getYear() + 1).withMonth(firstMonth).withDayOfMonth(1)
                            .withHour(0).withMinute(0);
                } else {
                    t = t.withMonth(nextMonth).withDayOfMonth(1).withHour(0).withMinute(0);
                }
                continue;
            }

            if (!dayMatches(t)) {
                ZonedDateTime nextDay = t.plusDays(1).withHour(0).withMinute(0);
                if (!nextDay.toInstant().isAfter(t.toInstant())) {
                    nextDay = t.plusHours(24).withHour(0).withMinute(0);
                }
                t = nextDay;
                continue;
            }

            int hour = t.getHour();
            if (!hours.get(hour)) {
                int nextHour = hours.nextSetBit(hour + 1);
                if (nextHour < 0) {
                    t = t.plusDays(1).withHour(0).withMinute(0);
                } else {
                    ZonedDateTime candidate = t.withHour(nextHour).withMinute(0);
                    if (candidate.getHour() != nextHour) {
                        // Spring-forward DST gap skipped nextHour.
                        t = candidate.plusHours(1).withMinute(0);
                    } else {
                        t = candidate;
                    }
                }
                continue;
            }

            int minute = t.getMinute();
            if (!minutes.get(minute)) {
                int nextMinute = minutes.nextSetBit(minute + 1);
                if (nextMinute < 0) {
                    Instant prev = t.toInstant();
                    ZonedDateTime candidate = t.plusHours(1).withMinute(0);
                    if (!candidate.toInstant().isAfter(prev)) {
                        candidate = Instant.ofEpochSecond(prev.getEpochSecond() + 3600)
                                .atZone(t.getZone())
                                .withMinute(0);
                    }
                    t = candidate;
                } else {
                    t = t.withMinute(nextMinute);
                }
                continue;
            }

            return t;
        }
        return null;
    }

    private boolean dayMatches(ZonedDateTime t) {
        boolean domMatch = doms.get(t.getDayOfMonth());
        int cronDow = t.getDayOfWeek().getValue() % 7; // Sunday=7 -> 0, Monday=1..Saturday=6
        boolean dowMatch = dows.get(cronDow);
        if (domWildcard && dowWildcard) {
            return domMatch && dowMatch;
        }
        if (domWildcard) {
            return dowMatch;
        }
        if (dowWildcard) {
            return domMatch;
        }
        return domMatch || dowMatch;
    }

    private static BitSet parseField(
            String field, int min, int max, Map<String, Integer> names, boolean allowSunday7) {
        if (field == null || field.isEmpty()) {
            throw new IllegalArgumentException("empty cron field");
        }
        BitSet bits = new BitSet(max + 1);
        for (String item : field.split(",", -1)) {
            if (item.isEmpty()) {
                throw new IllegalArgumentException("empty list item in " + field);
            }
            int slash = item.indexOf('/');
            String rangePart = slash >= 0 ? item.substring(0, slash) : item;
            int step = 1;
            if (slash >= 0) {
                String stepStr = item.substring(slash + 1);
                if (stepStr.isEmpty() || stepStr.indexOf('/') >= 0) {
                    throw new IllegalArgumentException("invalid step in " + item);
                }
                step = Integer.parseInt(stepStr);
                if (step <= 0) {
                    throw new IllegalArgumentException("step must be positive in " + item);
                }
            }

            int start;
            int end;
            if ("*".equals(rangePart)) {
                start = min;
                end = max;
            } else {
                int dash = rangePart.indexOf('-');
                if (dash < 0) {
                    start = parseValue(rangePart, min, max, names, allowSunday7);
                    end = slash >= 0 ? max : start;
                } else {
                    String lhs = rangePart.substring(0, dash);
                    String rhs = rangePart.substring(dash + 1);
                    if (lhs.isEmpty() || rhs.isEmpty() || rhs.indexOf('-') >= 0) {
                        throw new IllegalArgumentException("invalid range in " + item);
                    }
                    start = parseValue(lhs, min, max, names, allowSunday7);
                    int rawEnd = parseRawValue(rhs, names);
                    if (allowSunday7 && rawEnd == 7 && start <= 6) {
                        for (int v = start; v <= 7; v += step) {
                            bits.set(v == 7 ? 0 : v);
                        }
                        continue;
                    }
                    end = parseValue(rhs, min, max, names, allowSunday7);
                    if (end < start) {
                        throw new IllegalArgumentException("range end before start in " + item);
                    }
                }
            }

            for (int v = start; v <= end; v += step) {
                bits.set(v);
            }
        }
        if (bits.isEmpty()) {
            throw new IllegalArgumentException("cron field matched no values: " + field);
        }
        return bits;
    }

    private static int parseRawValue(String token, Map<String, Integer> names) {
        Integer named = names.get(token.toUpperCase(Locale.ROOT));
        if (named != null) {
            return named;
        }
        return Integer.parseInt(token);
    }

    private static int parseValue(
            String token, int min, int max, Map<String, Integer> names, boolean allowSunday7) {
        int val = parseRawValue(token, names);
        if (allowSunday7 && val == 7) {
            val = 0;
        }
        if (val < min || val > max) {
            throw new IllegalArgumentException("value " + token + " out of bounds [" + min + ".." + max + "]");
        }
        return val;
    }
}
