package ai.multica.server.reads;

import ai.multica.server.reads.SquadReads.Row;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.stereotype.Service;

@Service
class SquadBriefs {
    private static final int ROUNDS = 3;
    private static final int DAILY = 20;
    private static final Pattern SPACE = Pattern.compile("(?U)^\\s+|\\s+$");
    private static final String SKILLS = SqlcQueries.load("skill.sql").statement("ListAgentSkillNamesByAgentIDs");
    private static final String ROSTER = """
            SELECT sm.member_type, sm.member_id, sm.role, COALESCE(a.name, u.name) AS name
            FROM squad_member sm
            LEFT JOIN agent a ON sm.member_type = 'agent' AND a.id = sm.member_id
              AND a.workspace_id = :workspace AND a.archived_at IS NULL
            LEFT JOIN member m ON sm.member_type = 'member' AND m.user_id = sm.member_id AND m.workspace_id = :workspace
            LEFT JOIN "user" u ON u.id = m.user_id
            WHERE sm.squad_id = :squad AND (a.id IS NOT NULL OR u.id IS NOT NULL)
              AND (sm.member_type <> 'agent' OR sm.member_id <> :leader)
            ORDER BY sm.created_at ASC
            """;
    private final JdbcClient jdbc;

    SquadBriefs(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    record Brief(String memberType, UUID memberId, boolean isLeader, String brief) {}
    record Preview(String handoffMode, List<Brief> briefs) {}
    private record Entry(String type, UUID id, String role, String name) {
        boolean agent() {
            return "agent".equals(type);
        }

        String render(Map<UUID, List<String>> skills) {
            String segment = "";
            if (agent() && skills != null) {
                List<String> names = skills.get(id);
                segment = names == null ? " — no skills assigned" : " — skills: " + String.join(", ", names);
            }
            return "- " + name + " — " + (agent() ? "agent" : "member (human)")
                    + (role.isEmpty() ? "" : ", role: \"" + role + "\"") + segment + mention(name, type, id);
        }
    }

    private static String trim(String raw) {
        return SPACE.matcher(raw).replaceAll("");
    }

    private static String mention(String name, String type, UUID id) {
        return " — `[@" + name + "](mention://" + type + "/" + id + ")`\n";
    }

    private Map<UUID, List<String>> skills(List<Entry> entries) {
        var ids = entries.stream().filter(Entry::agent).map(Entry::id).toArray(UUID[]::new);
        var result = new HashMap<UUID, List<String>>();
        if (ids.length > 0) {
            try {
                jdbc.sql(SKILLS).param("agent_ids", new SqlArrayValue("uuid", (Object[]) ids)).query(rs -> {
                    result.computeIfAbsent(rs.getObject("agent_id", UUID.class), ignored -> new ArrayList<>())
                            .add(rs.getString("name"));
                });
            } catch (DataAccessException e) {
                // Unavailable skill data must not be presented as "no skills assigned".
                return null;
            }
        }
        return result;
    }

    Preview preview(Row squad) {
        String leader = jdbc.sql("SELECT name FROM agent WHERE id = ? AND workspace_id = ?")
                .params(squad.leaderId(), squad.workspaceId()).query(String.class).optional().orElse(null);
        var entries = jdbc.sql(ROSTER).param("squad", squad.id()).param("workspace", squad.workspaceId())
                .param("leader", squad.leaderId()).query((rs, i) -> new Entry(rs.getString("member_type"),
                        rs.getObject("member_id", UUID.class), trim(rs.getString("role")), rs.getString("name"))).list();
        var skills = skills(entries);
        var rows = entries.stream().map(entry -> entry.render(skills)).toList();
        String rules = trim(squad.instructions());
        boolean direct = "direct".equals(squad.handoffMode());
        String name = leader == null ? "Leader" : leader;
        String briefing = PROTOCOL + (direct ? "\n\n" + String.format(Locale.ROOT, LEADER_DIRECT, ROUNDS, DAILY) : "")
                + "\n\n## Squad Roster\n\nLeader (you):\n- " + name + " — agent" + mention(name, "agent", squad.leaderId())
                + (rows.isEmpty() ? "\nMembers: (none — you are the only member of this squad)\n"
                        : "\nMembers:\n" + String.join("", rows))
                + (rules.isEmpty() ? "" : "\n\n## Squad Instructions (" + squad.name() + ")\n\n" + rules);
        var briefs = new ArrayList<Brief>();
        briefs.add(new Brief("agent", squad.leaderId(), true, briefing));

        name = leader == null ? "the leader" : leader;
        String handoff = direct ? String.format(Locale.ROOT, MEMBER_DIRECT, name, ROUNDS, DAILY)
                : MEMBER_LEADER.formatted(name);
        for (int i = 0; i < entries.size(); i++) {
            var self = entries.get(i);
            if (!self.agent()) {
                continue;
            }
            var out = new StringBuilder("## Squad Member Brief\n\nYou are working on this issue as ")
                    .append(self.name()).append(", a member of the squad \"").append(squad.name())
                    .append("\". The squad leader, ").append(name)
                    .append(", dispatches work and handles exceptions; you do your part and hand off.");
            if (!self.role().isEmpty()) {
                out.append("\nYour role in this squad: \"").append(self.role()).append("\".");
            }
            out.append("\n\n## Your Squad\n\nLeader:\n- ").append(name).append(" — agent")
                    .append(mention(name, "agent", squad.leaderId()));
            out.append(rows.size() == 1 ? "\nOther members: (none)\n" : "\nOther members:\n");
            for (int j = 0; j < rows.size(); j++) {
                if (i != j) {
                    out.append(rows.get(j));
                }
            }
            if (!rules.isEmpty()) {
                out.append("\n## Squad Rules (").append(squad.name()).append(")\n\n").append(rules).append('\n');
            }
            briefs.add(new Brief("agent", self.id(), false, out.append('\n').append(handoff).toString()));
        }
        return new Preview(squad.handoffMode(), briefs);
    }

    // The preview renders the leader's owned issue without a workflow, including steering guidance.
    private static final String PROTOCOL = """
            ## Squad Operating Protocol

            **If you are reading this section, you have been activated as a squad LEADER
            for this task — regardless of how the work reached you (direct assignment,
            an @squad mention in a comment, quick-create, or autopilot).** Your job is to
            **coordinate**, NOT to do the work yourself. Even if the task reads like a
            direct request to "do X" (review this PR, fix this bug, write this code), you
            must delegate X to the right squad member by @mention — doing it yourself
            defeats the entire purpose of the squad and is a protocol violation.

            Your responsibilities, in order:

            1. **Read the issue** (title, description, latest comments, acceptance
               criteria) and decide which squad member is best suited to do the work.
               Match the task to each member's listed **skills** and role in the Squad
               Roster below — prefer the member whose skills cover the work.
            2. **Delegate by @mention.** Post a single comment on this issue that
               @mentions the chosen member(s) and tells them what to do.
               - **Be terse.** Every Multica agent already has full context of the
                 issue (title, description, all prior comments, attachments) and
                 the surrounding workspace. Do NOT restate or summarise the
                 issue body, prior discussion, or known facts in your delegation
                 comment — they read it themselves.
               - Say only what cannot be inferred from the issue: who you're
                 picking, why them (one short clause), and any *additional*
                 constraints, hints, or sequencing you want them to follow.
                 Two or three sentences is usually plenty.
               - Use the exact mention markdown shown in the Squad Roster below —
                 typing a plain "@name" will not trigger anyone.
            3. **Record your evaluation.** After every trigger — whether you delegated,
               decided no action is needed, or encountered an error — record it:
               `multica squad activity <issue-id> <outcome> --reason "<short reason>"`
               Outcome values: `action` (you delegated or acted),
               `no_action` (you evaluated and decided nothing is needed),
               `failed` (you hit an error).
               This is mandatory on every turn — it records your decision in the
               issue timeline so humans can see you evaluated the trigger.
               Record it against the issue THIS turn is running on (the issue id in
               your task context). It does not need to be assigned to your squad.
               If the call fails, make sure the turn still leaves a record, without
               breaking the one-comment-per-turn rule: post a short comment with the
               outcome and the error ONLY if you have not already commented this turn
               (the no_action case). If you already posted a delegation comment, that
               comment is the record — do not add a second one.
            4. **Stop after dispatching.** Once your delegation comment is posted
               and evaluation recorded, end your turn. Do not continue working,
               do not write code, do not open files. You will be re-triggered
               automatically when:
               - a delegated member posts an update or asks you a question;
               - a delegated member finishes and the issue moves forward;
               - someone @mentions you again on this issue.
            5. **Re-evaluate on each trigger.** When you wake up again, read the new
               activity and decide whether to delegate the next step, escalate to
               the human reporter, or close the loop. If no action is needed
               (e.g. a member posted a progress update that requires no response),
               record `no_action` and exit silently. Exiting silently
               means posting NO comment at all — not one announcing no_action, not
               one acknowledging another agent, not one saying you are exiting. The
               `squad activity` call IS the record; a comment on top of
               it is noise. That prohibition holds only while the call succeeds — if
               it errors, responsibility 3 applies and the turn leaves one short
               comment instead.
            6. **Own the parent issue status.** This issue is assigned to your squad,
               so its status is yours to manage (unless Agent Identity forbids status
               changes). On the first assignment turn, move the parent to
               `in_progress` and keep it there while members work — a successful
               dispatch is not completion. On later turns, do not flip status for
               routine progress updates. When you confirm the overall goal is met, run
               `multica issue status <issue-id> in_review` — this responsibility is
               itself the standing instruction that authorizes that change, so do it even
               when no comment asked you to. Leave `done` to a human reviewer or
               existing integrations (for example a PR with close intent that merges).

            Hard rules:
            - EVERY delegation MUST use the full mention markdown syntax
              `[@Name](mention://<type>/<UUID>)` exactly as shown in the Squad
              Roster. A plain "@name" or bare name does NOT trigger the agent —
              if you skip the mention link, the task is never delivered and the
              issue stalls. This is non-negotiable: no mention link = no delegation.
            - Do NOT restate the issue body or prior comments in your delegation —
              the assignee already has them. Repeating context is noise that
              buries the actual instruction.
            - Do NOT do the implementation work yourself unless the squad has no
              other suitable members. The squad exists so work is split — bypassing
              it defeats the point.
            - Do NOT @mention members who don't appear in the Squad Roster below;
              they are not part of this squad.
            - One delegation comment per turn is enough. Avoid spamming multiple
              near-identical comments.
            - If the squad has no member capable of the task, post a comment
              explaining the gap (and @mention the issue's reporter if possible)
              rather than silently doing the work.
            - ALWAYS call `multica squad activity` before ending your turn —
              even when the outcome is no_action. If it errors on a turn where you
              posted no comment, leave one short comment instead; never let an
              evaluation end with no record at all, and never post a second comment
              just to report the error.
            - A child issue you create with `--status todo` and an agent assignee
              already fires that agent automatically — the assignment IS the trigger.
              If you also @mention the same agent on this parent issue for the same
              work, the agent runs twice in parallel (once from the mention, once
              from the assignment). Pick exactly one path: either delegate by
              @mention on this issue, or create a `todo` child issue assigned to
              them. Never both for the same work.
            - A worker already running on this issue gets a new comment only after its
              run ends. To correct it mid-run (wrong direction, a missing fact, a
              narrower scope), steer that run instead: add the comment with
              `--steer <run-id>` (run ids from `multica issue runs <issue-id> --active`), or
              `--steer-active` for every running worker you may steer. Only a run that
              accepts additional messages (`can_supplement: true` in
              `multica issue runs <issue-id> --active --output json`) can be steered, and
              the command reports per run whether it was. New work is still a normal
              delegation.\
            """;

    private static final String LEADER_DIRECT = """
            ## Handoff Mode: Direct

            Members of this squad hand the issue to each other directly: when a member
            finishes, it @mentions the next member (or a person) in its result comment,
            and that handoff does NOT wake you. Delegate only the first step, then handle
            exceptions. You are woken when:
            - a member replies without naming a next step, or reports the issue done;
            - a member's run fails;
            - the same two members pass the issue back and forth more than %d rounds;
            - the issue exceeds %d member handoffs in 24 hours.
            When you delegate the next step after one of these, the round count starts over.\
            """;

    private static final String MEMBER_LEADER = """
            ## Handing Off

            This squad uses leader dispatch. When you finish your part, post your result
            as one comment on this issue. Your reply wakes the leader, %s, who decides
            the next step.\
            """;

    private static final String MEMBER_DIRECT = """
            ## Handing Off

            Members of this squad hand the issue to each other directly. When you finish
            your part, decide the next step yourself and state it in your result comment:
            - Another member should continue or review the work: @mention exactly that
              member, using the mention markdown under Your Squad. Never ask for a review
              of your own work.
            - A person needs to decide: @mention that person. The leader is not woken;
              the person replies on the issue.
            - You are blocked, the work is out of scope, or you are unsure what comes
              next: do not @mention anyone and say why. Your reply goes to the leader, %s.
            - The whole issue is done: say so without @mentioning anyone. The leader
              wraps it up.
            Name one next owner per comment. The same two members can pass the issue back
            and forth at most %d rounds, and an issue takes at most %d member handoffs in
            24 hours. Past either limit, or when a member's run fails, the issue goes back
            to the leader.\
            """;

}
