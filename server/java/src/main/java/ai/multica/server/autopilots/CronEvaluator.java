package ai.multica.server.autopilots;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.YearMonth;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.zone.ZoneOffsetTransition;
import java.time.zone.ZoneRules;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

/**
 * Standard 5-field cron parser and DST-aware wall-clock schedule evaluator matching
 * {@code service/cron.go} ({@code robfig/cron/v3} + {@code wallClockSchedule}).
 */
public final class CronEvaluator {
    private static final int SEARCH_YEAR_HORIZON = 5;

    private static final Map<String, Integer> MONTHS = Map.ofEntries(
            Map.entry("JAN", 1),
            Map.entry("FEB", 2),
            Map.entry("MAR", 3),
            Map.entry("APR", 4),
            Map.entry("MAY", 5),
            Map.entry("JUN", 6),
            Map.entry("JUL", 7),
            Map.entry("AUG", 8),
            Map.entry("SEP", 9),
            Map.entry("OCT", 10),
            Map.entry("NOV", 11),
            Map.entry("DEC", 12));

    private static final Map<String, Integer> DOWS = Map.of(
            "SUN", 0,
            "MON", 1,
            "TUE", 2,
            "WED", 3,
            "THU", 4,
            "FRI", 5,
            "SAT", 6);

    private CronEvaluator() {}

    public static ZoneId parseTimezone(String timezone) {
        String tz = (timezone == null || timezone.isEmpty()) ? "UTC" : timezone;
        try {
            return ZoneId.of(tz);
        } catch (DateTimeException e) {
            throw new IllegalTimezoneException("invalid timezone \"" + tz + "\": " + e.getMessage());
        }
    }

    public static void validateTimezone(String timezone) {
        parseTimezone(timezone);
    }

    public static Optional<Instant> nextOccurrenceAfterUtc(String cronExpr, String timezone, Instant after) {
        List<Instant> list = nextOccurrencesAfterUtc(cronExpr, timezone, after, 1);
        return list.isEmpty() ? Optional.empty() : Optional.of(list.get(0));
    }

    public static List<Instant> nextOccurrencesAfterUtc(String cronExpr, String timezone, Instant after, int count) {
        ZoneId defaultZone = parseTimezone(timezone);
        ParsedCron cron = parse(cronExpr, defaultZone);
        if (count <= 0) {
            return List.of();
        }
        List<Instant> out = new ArrayList<>(count);
        Instant cursor = after;
        for (int i = 0; i < count; i++) {
            Optional<Instant> next = cron.nextAfter(cursor);
            if (next.isEmpty()) {
                break;
            }
            out.add(next.get());
            cursor = next.get();
        }
        return out;
    }

    public static final class IllegalCronException extends IllegalArgumentException {
        public IllegalCronException(String message) {
            super(message);
        }
    }

    public static final class IllegalTimezoneException extends IllegalArgumentException {
        public IllegalTimezoneException(String message) {
            super(message);
        }
    }

    private record ParsedCron(
            BitSet minutes,
            BitSet hours,
            BitSet doms,
            BitSet months,
            BitSet dows,
            boolean domStar,
            boolean dowStar,
            boolean fixedTime,
            ZoneId zone) {

        Optional<Instant> nextAfter(Instant after) {
            ZoneRules rules = zone.getRules();
            // Advance to the next whole minute boundary in the schedule's timezone.
            ZonedDateTime startZdt = after.atZone(zone).plusMinutes(1).withSecond(0).withNano(0);
            // If after fell inside a DST overlap or right before a transition, back up slightly in local date
            // and filter strictly by candidate.isAfter(after) so no valid instant is missed.
            ZonedDateTime probeStart = after.minusSeconds(7200).atZone(zone);
            LocalDate date = probeStart.toLocalDate();
            int startYear = startZdt.getYear();
            int maxYear = startYear + SEARCH_YEAR_HORIZON;

            while (date.getYear() <= maxYear) {
                int month = date.getMonthValue();
                if (!months.get(month)) {
                    date = LocalDate.of(date.getYear(), month, 1).plusMonths(1);
                    continue;
                }
                int maxDom = YearMonth.of(date.getYear(), month).lengthOfMonth();
                if (!dayMatches(date, maxDom)) {
                    date = date.plusDays(1);
                    continue;
                }

                Instant bestForDay = findFirstInstantOnDate(date, after, rules);
                if (bestForDay != null) {
                    return Optional.of(bestForDay);
                }
                date = date.plusDays(1);
            }
            return Optional.empty();
        }

        private Instant findFirstInstantOnDate(LocalDate date, Instant after, ZoneRules rules) {
            Instant best = null;
            for (int h = hours.nextSetBit(0); h >= 0 && h <= 23; h = hours.nextSetBit(h + 1)) {
                for (int m = minutes.nextSetBit(0); m >= 0 && m <= 59; m = minutes.nextSetBit(m + 1)) {
                    LocalDateTime ldt = LocalDateTime.of(date, LocalTime.of(h, m));
                    List<ZoneOffset> validOffsets = rules.getValidOffsets(ldt);
                    if (validOffsets.size() == 1) {
                        Instant candidate = ldt.toInstant(validOffsets.get(0));
                        if (candidate.isAfter(after) && (best == null || candidate.isBefore(best))) {
                            best = candidate;
                        }
                    } else if (validOffsets.size() >= 2) {
                        if (fixedTime) {
                            // cron(8) wall-clock rule: repeated wall time fires once on the first pass.
                            Instant firstPass = ldt.toInstant(validOffsets.get(0));
                            if (firstPass.isAfter(after) && (best == null || firstPass.isBefore(best))) {
                                best = firstPass;
                            }
                        } else {
                            // Elapsed-time schedules (e.g. "0 * * * *") fire in every real elapsed hour.
                            for (ZoneOffset offset : validOffsets) {
                                Instant candidate = ldt.toInstant(offset);
                                if (candidate.isAfter(after) && (best == null || candidate.isBefore(best))) {
                                    best = candidate;
                                }
                            }
                        }
                    } else {
                        // Spring-forward gap: wall time does not exist.
                        if (fixedTime) {
                            ZoneOffsetTransition trans = rules.getTransition(ldt);
                            if (trans != null) {
                                Instant jumpInstant = trans.getInstant();
                                if (jumpInstant.isAfter(after) && (best == null || jumpInstant.isBefore(best))) {
                                    best = jumpInstant;
                                }
                            }
                        }
                    }
                }
            }
            return best;
        }

        private boolean dayMatches(LocalDate date, int maxDom) {
            int dom = date.getDayOfMonth();
            if (dom > maxDom) {
                return false;
            }
            // Java DayOfWeek: MONDAY=1..SUNDAY=7 -> map SUNDAY to 0.
            int dow = date.getDayOfWeek().getValue() % 7;
            boolean domMatch = doms.get(dom);
            boolean dowMatch = dows.get(dow);
            if (domStar && dowStar) {
                return true;
            }
            if (domStar) {
                return dowMatch;
            }
            if (dowStar) {
                return domMatch;
            }
            // cron(8) rule: when both DOM and DOW are restricted (neither starts with *), match union.
            return domMatch || dowMatch;
        }
    }

    private static ParsedCron parse(String rawExpr, ZoneId defaultZone) {
        if (rawExpr == null) {
            throw new IllegalCronException("parse cron: empty spec string");
        }
        String expr = rawExpr.strip();
        if (expr.isEmpty()) {
            throw new IllegalCronException("parse cron: empty spec string");
        }

        ZoneId effectiveZone = defaultZone;
        if (expr.startsWith("TZ=") || expr.startsWith("CRON_TZ=")) {
            int spaceIdx = expr.indexOf(' ');
            if (spaceIdx < 0) {
                throw new IllegalCronException("parse cron: missing schedule after timezone prefix \"" + rawExpr + "\"");
            }
            int eqIdx = expr.indexOf('=');
            String prefixTz = expr.substring(eqIdx + 1, spaceIdx).strip();
            if (prefixTz.isEmpty()) {
                throw new IllegalCronException("parse cron: empty timezone in prefix");
            }
            try {
                effectiveZone = ZoneId.of(prefixTz);
            } catch (DateTimeException e) {
                throw new IllegalCronException("parse cron: provided bad location " + prefixTz + ": " + e.getMessage());
            }
            expr = expr.substring(spaceIdx + 1).strip();
            if (expr.isEmpty()) {
                throw new IllegalCronException("parse cron: empty spec string");
            }
        }

        if (expr.startsWith("@")) {
            return parseDescriptor(expr, effectiveZone);
        }

        String[] fields = expr.split("\\s+");
        if (fields.length != 5) {
            throw new IllegalCronException("parse cron: expected exactly 5 fields, found " + fields.length + ": " + expr);
        }

        BitSet minutes = parseField(fields[0], 0, 59, Map.of(), false);
        BitSet hours = parseField(fields[1], 0, 23, Map.of(), false);
        BitSet doms = parseField(fields[2], 1, 31, Map.of(), false);
        BitSet months = parseField(fields[3], 1, 12, MONTHS, false);
        BitSet dows = parseField(fields[4], 0, 6, DOWS, true);

        boolean domStar = isWildcardPrefix(fields[2]);
        boolean dowStar = isWildcardPrefix(fields[4]);
        boolean fixedTime = !fields[0].startsWith("*") && !fields[1].startsWith("*");

        return new ParsedCron(minutes, hours, doms, months, dows, domStar, dowStar, fixedTime, effectiveZone);
    }

    private static boolean isWildcardPrefix(String field) {
        return field.startsWith("*") || field.startsWith("?");
    }

    private static ParsedCron parseDescriptor(String descriptor, ZoneId zone) {
        String lower = descriptor.toLowerCase(Locale.ROOT);
        return switch (lower) {
            case "@yearly", "@annually" -> parse("0 0 1 1 *", zone);
            case "@monthly" -> parse("0 0 1 * *", zone);
            case "@weekly" -> parse("0 0 * * 0", zone);
            case "@daily", "@midnight" -> parse("0 0 * * *", zone);
            case "@hourly" -> parse("0 * * * *", zone);
            default -> throw new IllegalCronException("parse cron: unrecognized descriptor " + descriptor);
        };
    }

    private static BitSet parseField(
            String field,
            int min,
            int max,
            Map<String, Integer> names,
            boolean allowSundaySeven) {
        if (field.isEmpty()) {
            throw new IllegalCronException("parse cron: empty field");
        }
        BitSet bits = new BitSet(max + 1);
        String[] parts = field.split(",", -1);
        for (String part : parts) {
            if (part.isEmpty()) {
                throw new IllegalCronException("parse cron: empty list item in " + field);
            }
            parseRangeAndStep(part, min, max, names, allowSundaySeven, bits);
        }
        if (bits.isEmpty()) {
            throw new IllegalCronException("parse cron: field matched no values: " + field);
        }
        return bits;
    }

    private static void parseRangeAndStep(
            String expr,
            int min,
            int max,
            Map<String, Integer> names,
            boolean allowSundaySeven,
            BitSet out) {
        String[] slashParts = expr.split("/", -1);
        if (slashParts.length > 2) {
            throw new IllegalCronException("parse cron: too many slashes: " + expr);
        }
        String rangePart = slashParts[0];
        boolean hasStep = slashParts.length == 2;
        int step = 1;
        if (hasStep) {
            step = parseNumber(slashParts[1], Map.of(), false);
            if (step <= 0 || step > (max - min + 1)) {
                throw new IllegalCronException("parse cron: invalid step in " + expr);
            }
        }

        int start;
        int end;
        if ("*".equals(rangePart) || "?".equals(rangePart)) {
            start = min;
            end = max;
        } else {
            String[] dashParts = rangePart.split("-", -1);
            if (dashParts.length > 2) {
                throw new IllegalCronException("parse cron: too many hyphens: " + expr);
            }
            start = parseValueInBounds(dashParts[0], min, max, names, allowSundaySeven);
            if (dashParts.length == 1) {
                end = hasStep ? max : start;
            } else {
                int rawEnd = parseRawNumber(dashParts[1], names);
                if (allowSundaySeven && rawEnd == 7) {
                    // In a range such as "5-7" (Fri-Sun) or "1-7", 7 represents Sunday at the end of week.
                    if (start <= 6) {
                        for (int v = start; v <= 6; v += step) {
                            out.set(v);
                        }
                        if ((7 - start) % step == 0) {
                            out.set(0);
                        }
                        return;
                    }
                    end = 0;
                } else {
                    end = parseValueInBounds(dashParts[1], min, max, names, allowSundaySeven);
                }
            }
        }

        if (start > end) {
            throw new IllegalCronException("parse cron: beginning of range (" + start + ") beyond end (" + end + ")");
        }
        for (int v = start; v <= end; v += step) {
            out.set(v);
        }
    }

    private static int parseValueInBounds(
            String token,
            int min,
            int max,
            Map<String, Integer> names,
            boolean allowSundaySeven) {
        int val = parseNumber(token, names, allowSundaySeven);
        if (val < min || val > max) {
            throw new IllegalCronException("parse cron: value " + token + " out of bounds [" + min + ", " + max + "]");
        }
        return val;
    }

    private static int parseNumber(String token, Map<String, Integer> names, boolean allowSundaySeven) {
        int val = parseRawNumber(token, names);
        if (allowSundaySeven && val == 7) {
            return 0;
        }
        return val;
    }

    private static int parseRawNumber(String token, Map<String, Integer> names) {
        if (token.isEmpty()) {
            throw new IllegalCronException("parse cron: empty token");
        }
        Integer named = names.get(token.toUpperCase(Locale.ROOT));
        if (named != null) {
            return named;
        }
        for (int i = 0; i < token.length(); i++) {
            char c = token.charAt(i);
            if (c < '0' || c > '9') {
                throw new IllegalCronException("parse cron: failed to parse int from " + token);
            }
        }
        try {
            return Integer.parseInt(token);
        } catch (NumberFormatException e) {
            throw new IllegalCronException("parse cron: failed to parse int from " + token);
        }
    }
}
