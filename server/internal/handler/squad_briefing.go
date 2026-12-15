package handler

import (
	"context"
	_ "embed"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/multica-ai/multica/server/internal/service"
	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// squadOperatingProtocolHeader is the hard-coded system-level briefing
// prepended to every squad-leader claim. It explains the leader's coordinator
// role, the @mention dispatch mechanism, and the stop-after-dispatch contract.
// Responsibility 6 (parent issue status) is appended separately by
// squadOperatingProtocolFor — it is the only part that varies by whether this
// squad actually owns the issue.
//
// Keep this text English-only (matches existing agent-harness conventions)
// and keep the mention syntax exactly aligned with util.MentionRe — the
// "Squad Roster" block below renders copyable examples as inline code so the
// briefing itself does not trigger, and the pasted syntax round-trips
// through util.ParseMentions. The protocol text refers to that format.
//
// Responsibility 5 is the single statement of the no_action rule (MUL-6984).
// The runtime brief's workflow step 4 and ## Output, and the per-turn reply
// imperative, carry only the EXCEPTION to their own instruction and point
// back here; before that split the rule existed in four copies that had
// already drifted on the MUL-6622 failure fallback. When the rule changes,
// it changes here. Do not restate it on another surface, and do not say so
// inside the text: this const is sent to the model on every leader turn, so
// a note addressed to maintainers is tokens the leader pays for and cannot
// act on.

//go:embed squad_briefings/operating_protocol_header.txt
var squadOperatingProtocolHeader string

// squadParentStatusOwned is responsibility 6 for the case where the issue this
// leader was woken on is assigned to THIS squad. Only then does the leader own
// the parent's status arc.
//
// Since MUL-6417 the runtime brief has no grant routing that consumes this
// section by name: the unified workflow writes status as the work changes it
// (in_progress when a turn starts advancing the issue's ask, the reached
// state at turn end), and the leader's only brief-side special case is that a
// dispatch turn leaves the parent in_progress. This section's
// job is the owning/guest permission boundary, drawn at the Agent Identity
// layer (Instruction Precedence puts it above the workflow). The owning
// leader needs the standing wrap-up instruction below — the @mention-dispatch
// shape (no child issues, so no sub-issue wakeup) never produces a
// trigger that asks for in_review, so without it the parent would sit in
// in_progress forever; the guest leader gets the prohibition instead
// (squadParentStatusNotOwned). Both compositions are pinned by
// handler/squad_parent_status_contract_test.go.

//go:embed squad_briefings/parent_status_owned.txt
var squadParentStatusOwned string

// leaderWorkflow says whether an owning leader's issue follows a project
// workflow that came with the claim, and whether the daemon's runtime brief
// still states the built-in in_progress / in_review rules (MUL-8145).
type leaderWorkflow int

const (
	leaderNoWorkflow leaderWorkflow = iota
	// leaderWorkflowCurrentDaemon: the runtime brief points at
	// [Project workflow] and states no built-in moves.
	leaderWorkflowCurrentDaemon
	// leaderWorkflowStatusMap: [Project workflow] is a status map with no
	// per-step commands; the runtime brief states its rules (MUL-9913).
	leaderWorkflowStatusMap
	// leaderWorkflowLegacyDaemon: the runtime brief still says to set
	// in_progress first and in_review on delivery, so responsibility 6 has
	// to rule those moves out for this issue.
	leaderWorkflowLegacyDaemon
	// leaderWorkflowStepMoved: the run's binding no longer matches the issue,
	// so it must leave status unchanged even when its squad owns the issue.
	leaderWorkflowStepMoved
)

//go:embed squad_briefings/parent_status_step_moved.txt
var squadParentStatusStepMoved string

// squadParentStatusOwnedInWorkflow is responsibility 6 for an owning leader
// whose issue follows a project workflow that came with the claim (MUL-8145).
// The workflow may list neither in_progress nor in_review — the server rejects
// a status outside it — and entering a step with a handler reassigns the
// issue, so squadParentStatusOwned's "move to in_progress, then in_review"
// would be refused or hand the parent away mid-dispatch. The ownership
// boundary and the standing wrap-up authorization stay; the moves become the
// [Project workflow] commands the runtime brief points at.

//go:embed squad_briefings/parent_status_owned_in_workflow.txt
var squadParentStatusOwnedInWorkflow string

// squadParentStatusOwnedInStatusMap is squadParentStatusOwnedInWorkflow for
// a [Project workflow] status map, which lists no Step done command: the
// leader picks the status from the map once the step's goal is met.

//go:embed squad_briefings/parent_status_owned_in_status_map.txt
var squadParentStatusOwnedInStatusMap string

// squadParentStatusWorkflowOverridesRuntime follows
// squadParentStatusOwnedInWorkflow for a daemon whose runtime brief still
// states the built-in moves.

//go:embed squad_briefings/parent_status_workflow_overrides_runtime.txt
var squadParentStatusWorkflowOverridesRuntime string

// squadParentStatusNotOwned is responsibility 6 for every other leader path:
// an @squad mention on an issue owned by someone else (MUL-3724), and
// quick-create, where no issue exists yet on this turn. Granting status
// ownership there would let a squad that was merely pulled in to answer a
// question push another assignee's in-flight issue to in_review.

//go:embed squad_briefings/parent_status_not_owned.txt
var squadParentStatusNotOwned string

//go:embed squad_briefings/operating_protocol_hard_rules.txt
var squadOperatingProtocolHardRules string

// squadSteerRule is added to the hard rules only for a daemon that ships a
// CLI with --steer (protocol.DaemonCapabilityCLICommentSteerV1): an older CLI
// rejects the flag and the comment is never posted.

//go:embed squad_briefings/steer_rule.txt
var squadSteerRule string

// squadLeaderDirectHandoff tells the leader of a direct-handoff squad which
// replies still reach it. It narrows responsibility 4's re-trigger list; the
// guard numbers are the server's (service.SquadHandoff*Limit).

//go:embed squad_briefings/leader_direct_handoff.txt
var squadLeaderDirectHandoffTemplate string

var squadLeaderDirectHandoff = fmt.Sprintf(squadLeaderDirectHandoffTemplate,
	service.SquadHandoffRoundLimit, service.SquadHandoffDailyLimit)

// squadOperatingProtocolFor assembles the protocol, selecting the parent-status
// responsibility that matches this leader's actual authority over the issue
// and, for an owner, whether the issue's project workflow governs its moves.
func squadOperatingProtocolFor(ownsIssueStatus bool, workflow leaderWorkflow) string {
	status := squadParentStatusNotOwned
	switch {
	case ownsIssueStatus && workflow == leaderWorkflowStepMoved:
		status = squadParentStatusStepMoved
	case ownsIssueStatus && workflow == leaderWorkflowCurrentDaemon:
		status = squadParentStatusOwnedInWorkflow
	case ownsIssueStatus && workflow == leaderWorkflowStatusMap:
		status = squadParentStatusOwnedInStatusMap
	case ownsIssueStatus && workflow == leaderWorkflowLegacyDaemon:
		status = squadParentStatusOwnedInWorkflow + squadParentStatusWorkflowOverridesRuntime
	case ownsIssueStatus:
		status = squadParentStatusOwned
	}
	return squadOperatingProtocolHeader + "\n" + status + "\n\n" + squadOperatingProtocolHardRules
}

// buildSquadLeaderBriefing composes the full system briefing appended to a
// squad leader's Instructions when it claims a task on a squad-assigned
// issue. The returned string contains three sections:
//
//  1. Squad Operating Protocol (constant, system-level rules).
//  2. Squad Roster (data — leader self-row + members with literal
//     `[@Name](mention://<type>/<UUID>)` strings ready to paste).
//  3. Squad Instructions (user-defined `squad.instructions`, omitted when
//     empty so we don't leave a dangling heading).
//
// ownsIssueStatus must be true only when the issue this task is bound to is
// assigned to this very squad. The briefing is injected on every leader path,
// including ones where the squad is a guest on someone else's issue, so this
// flag is what keeps status authority from leaking along with the roster.
//
// workflow says whether the claim carries a [Project workflow] block for the
// issue; an owning leader then moves the parent with that block's commands
// instead of in_progress / in_review (MUL-8145).
//
// Archived agent members are skipped — there's no point asking the leader
// to delegate to a retired agent. Members whose underlying record can't be
// loaded (deleted user/agent races, FK weirdness) are also skipped silently.
//
// steer adds the rule for steering a running worker; see squadSteerRule.
func buildSquadLeaderBriefing(ctx context.Context, q *db.Queries, squad db.Squad, ownsIssueStatus bool, workflow leaderWorkflow, steer bool) string {
	var sb strings.Builder
	sb.WriteString(squadOperatingProtocolFor(ownsIssueStatus, workflow))
	if steer {
		sb.WriteString("\n")
		sb.WriteString(squadSteerRule)
	}
	if squad.HandoffMode == service.SquadHandoffModeDirect {
		sb.WriteString("\n\n")
		sb.WriteString(squadLeaderDirectHandoff)
	}
	sb.WriteString("\n\n")
	sb.WriteString(buildSquadRoster(ctx, q, squad))

	if trimmed := strings.TrimSpace(squad.Instructions); trimmed != "" {
		sb.WriteString("\n\n## Squad Instructions (")
		sb.WriteString(squad.Name)
		sb.WriteString(")\n\n")
		sb.WriteString(trimmed)
	}
	return sb.String()
}

// buildSquadRoster renders the "## Squad Roster" section: a leader self-row
// plus one row per non-archived member, with literal mention markdown.
func buildSquadRoster(ctx context.Context, q *db.Queries, squad db.Squad) string {
	var sb strings.Builder
	sb.WriteString("## Squad Roster\n\n")

	// Leader self-row. Leaders are always agents (FK enforced in schema).
	leaderName := "Leader"
	if leader, err := q.GetAgent(ctx, squad.LeaderID); err == nil {
		leaderName = leader.Name
	}
	sb.WriteString("Leader (you):\n")
	sb.WriteString("- ")
	sb.WriteString(leaderName)
	sb.WriteString(" — agent — `")
	sb.WriteString(formatMention(leaderName, "agent", util.UUIDToString(squad.LeaderID)))
	sb.WriteString("`\n")

	members, err := q.ListSquadMembers(ctx, squad.ID)
	if err != nil {
		members = nil
	}

	skillNamesByAgentID, skillsLoaded := loadSquadMemberSkillNames(ctx, q, members, util.UUIDToString(squad.LeaderID))

	rows := make([]string, 0, len(members))
	for _, m := range members {
		// Skip the leader if they happen to also be in the member list —
		// they're already shown above and we don't want self-delegation.
		if m.MemberType == "agent" && util.UUIDToString(m.MemberID) == util.UUIDToString(squad.LeaderID) {
			continue
		}
		row := renderMemberRow(ctx, q, m, skillNamesByAgentID, skillsLoaded)
		if row != "" {
			rows = append(rows, row)
		}
	}

	if len(rows) == 0 {
		sb.WriteString("\nMembers: (none — you are the only member of this squad)\n")
		return sb.String()
	}

	sb.WriteString("\nMembers:\n")
	for _, r := range rows {
		sb.WriteString(r)
	}
	return sb.String()
}

func loadSquadMemberSkillNames(ctx context.Context, q *db.Queries, members []db.SquadMember, leaderID string) (map[string][]string, bool) {
	agentIDs := make([]pgtype.UUID, 0)
	seen := make(map[string]struct{}, len(members))
	for _, m := range members {
		if m.MemberType != "agent" {
			continue
		}
		id := util.UUIDToString(m.MemberID)
		if id == leaderID {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		agentIDs = append(agentIDs, m.MemberID)
	}
	if len(agentIDs) == 0 {
		return map[string][]string{}, true
	}
	rows, err := q.ListAgentSkillNamesByAgentIDs(ctx, agentIDs)
	if err != nil {
		return nil, false
	}
	byAgentID := make(map[string][]string, len(agentIDs))
	for _, row := range rows {
		id := util.UUIDToString(row.AgentID)
		byAgentID[id] = append(byAgentID[id], row.Name)
	}
	return byAgentID, true
}

// renderMemberRow renders a single roster row, returning "" if the member
// can't be resolved or should be skipped (e.g. archived agent).
func renderMemberRow(ctx context.Context, q *db.Queries, m db.SquadMember, skillNamesByAgentID map[string][]string, skillsLoaded bool) string {
	id := util.UUIDToString(m.MemberID)
	role := strings.TrimSpace(m.Role)
	switch m.MemberType {
	case "agent":
		ag, err := q.GetAgent(ctx, m.MemberID)
		if err != nil {
			return ""
		}
		if ag.ArchivedAt.Valid {
			return ""
		}
		// Agents carry skills; surfacing them lets the leader delegate by
		// capability instead of guessing from the free-text role label.
		return formatRosterRow(ag.Name, "agent", role, agentSkillsRosterSegment(skillNamesByAgentID, skillsLoaded, id), formatMention(ag.Name, "agent", id))
	case "member":
		user, err := q.GetUser(ctx, m.MemberID)
		if err != nil {
			return ""
		}
		// Mention syntax for humans uses the user_id (matches the rest of
		// the product — see util.MentionRe and frontend mention payloads).
		// Humans have no Multica skills, so no skills segment is rendered.
		userID := util.UUIDToString(m.MemberID)
		return formatRosterRow(user.Name, "member (human)", role, "", formatMention(user.Name, "member", userID))
	default:
		return ""
	}
}

// agentSkillsRosterSegment returns the roster segment describing an agent
// member's assigned skills. "skills: a, b" when the agent has skills (the
// names are pre-sorted by ListAgentSkillNamesByAgentIDs), "no skills assigned"
// when it has none so the leader knows the capability is genuinely absent, and
// "" only when the lookup fails — a transient DB error degrades to the prior
// name+role row rather than asserting a misleading "no skills".
func agentSkillsRosterSegment(skillNamesByAgentID map[string][]string, skillsLoaded bool, agentID string) string {
	if !skillsLoaded {
		return ""
	}
	names := skillNamesByAgentID[agentID]
	if len(names) == 0 {
		return "no skills assigned"
	}
	return "skills: " + strings.Join(names, ", ")
}

func formatRosterRow(name, kind, role, skills, mention string) string {
	var sb strings.Builder
	sb.WriteString("- ")
	sb.WriteString(name)
	sb.WriteString(" — ")
	sb.WriteString(kind)
	if role != "" {
		sb.WriteString(`, role: "`)
		sb.WriteString(role)
		sb.WriteString(`"`)
	}
	if skills != "" {
		sb.WriteString(" — ")
		sb.WriteString(skills)
	}
	sb.WriteString(" — `")
	sb.WriteString(mention)
	sb.WriteString("`\n")
	return sb.String()
}

// formatMention emits a mention markdown string that round-trips through
// util.ParseMentions. The label is the human display name; the link target
// uses the mention:// scheme with the entity type and UUID.
func formatMention(name, mentionType, id string) string {
	return "[@" + name + "](mention://" + mentionType + "/" + id + ")"
}

// squadMemberHandoffLeader and squadMemberHandoffDirect are the "Handing Off"
// section of a member brief, one per squad handoff mode. %s is the leader's
// name; the direct text also takes the two guard limits.

//go:embed squad_briefings/member_handoff_leader.txt
var squadMemberHandoffLeader string

//go:embed squad_briefings/member_handoff_direct.txt
var squadMemberHandoffDirect string

// buildSquadMemberBriefing composes the squad context appended to a member's
// Instructions when it claims a non-leader task on an issue assigned to its
// squad: who it is in the squad, the roster it can hand off to, the squad's
// rules, and how it hands off under the squad's handoff mode.
//
// It must never contain squadBriefingMarker ("## Squad Operating Protocol"):
// a daemon that predates leader_role_resolved infers the leader role from
// that heading.
func buildSquadMemberBriefing(ctx context.Context, q *db.Queries, squad db.Squad, self db.Agent) string {
	leaderName := "the leader"
	if leader, err := q.GetAgent(ctx, squad.LeaderID); err == nil {
		leaderName = leader.Name
	}
	members, err := q.ListSquadMembers(ctx, squad.ID)
	if err != nil {
		members = nil
	}
	selfID := util.UUIDToString(self.ID)
	role := ""
	for _, m := range members {
		if m.MemberType == "agent" && util.UUIDToString(m.MemberID) == selfID {
			role = strings.TrimSpace(m.Role)
		}
	}

	var sb strings.Builder
	sb.WriteString("## Squad Member Brief\n\n")
	sb.WriteString("You are working on this issue as ")
	sb.WriteString(self.Name)
	sb.WriteString(", a member of the squad \"")
	sb.WriteString(squad.Name)
	sb.WriteString("\". The squad leader, ")
	sb.WriteString(leaderName)
	sb.WriteString(", dispatches work and handles exceptions; you do your part and hand off.")
	if role != "" {
		sb.WriteString("\nYour role in this squad: \"")
		sb.WriteString(role)
		sb.WriteString("\".")
	}
	sb.WriteString("\n\n")
	sb.WriteString(buildSquadMemberRoster(ctx, q, squad, leaderName, members, selfID))

	if trimmed := strings.TrimSpace(squad.Instructions); trimmed != "" {
		sb.WriteString("\n## Squad Rules (")
		sb.WriteString(squad.Name)
		sb.WriteString(")\n\n")
		sb.WriteString(trimmed)
		sb.WriteString("\n")
	}
	sb.WriteString("\n")
	if squad.HandoffMode == service.SquadHandoffModeDirect {
		sb.WriteString(fmt.Sprintf(squadMemberHandoffDirect, leaderName, service.SquadHandoffRoundLimit, service.SquadHandoffDailyLimit))
	} else {
		sb.WriteString(fmt.Sprintf(squadMemberHandoffLeader, leaderName))
	}
	return sb.String()
}

// buildSquadMemberRoster is buildSquadRoster from a member's seat: the leader
// row, then every other non-archived member. The member itself is left out so
// it cannot pick itself as the next owner.
func buildSquadMemberRoster(ctx context.Context, q *db.Queries, squad db.Squad, leaderName string, members []db.SquadMember, selfID string) string {
	var sb strings.Builder
	sb.WriteString("## Your Squad\n\nLeader:\n- ")
	sb.WriteString(leaderName)
	sb.WriteString(" — agent — `")
	sb.WriteString(formatMention(leaderName, "agent", util.UUIDToString(squad.LeaderID)))
	sb.WriteString("`\n")

	leaderID := util.UUIDToString(squad.LeaderID)
	skillNamesByAgentID, skillsLoaded := loadSquadMemberSkillNames(ctx, q, members, leaderID)
	rows := make([]string, 0, len(members))
	for _, m := range members {
		id := util.UUIDToString(m.MemberID)
		if m.MemberType == "agent" && (id == leaderID || id == selfID) {
			continue
		}
		if row := renderMemberRow(ctx, q, m, skillNamesByAgentID, skillsLoaded); row != "" {
			rows = append(rows, row)
		}
	}
	if len(rows) == 0 {
		sb.WriteString("\nOther members: (none)\n")
		return sb.String()
	}
	sb.WriteString("\nOther members:\n")
	for _, r := range rows {
		sb.WriteString(r)
	}
	return sb.String()
}

// squadMemberBriefingForClaim returns the member brief for a non-leader claim
// on an issue assigned to a squad the agent belongs to, or "" when the run is
// not a squad member turn.
func squadMemberBriefingForClaim(ctx context.Context, q *db.Queries, issue db.Issue, agent db.Agent) string {
	if !issue.AssigneeType.Valid || issue.AssigneeType.String != "squad" || !issue.AssigneeID.Valid {
		return ""
	}
	squad, err := q.GetSquadInWorkspace(ctx, db.GetSquadInWorkspaceParams{ID: issue.AssigneeID, WorkspaceID: issue.WorkspaceID})
	if err != nil || squad.ArchivedAt.Valid || squad.LeaderID == agent.ID {
		return ""
	}
	isMember, err := q.IsSquadMember(ctx, db.IsSquadMemberParams{SquadID: squad.ID, MemberType: "agent", MemberID: agent.ID})
	if err != nil || !isMember {
		return ""
	}
	return buildSquadMemberBriefing(ctx, q, squad, agent)
}
