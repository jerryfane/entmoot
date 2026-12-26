package membership

import (
	"bytes"
	"sort"

	"entmoot/pkg/entmoot"
)

// kindRank orders records that share a timestamp. The order is a decision, not
// an accident:
//   - joins first, so somebody admitted in the same instant is a member when
//     the records that follow are judged;
//   - then rekeys, which are a leave and a join of one person;
//   - then authority records, so a removal beats a join made at the same
//     moment: admitting is recoverable, failing to remove is not;
//   - leaves last, so a member who leaves at the same instant as anything else
//     still ends up outside the group.
func kindRank(kind Kind) int {
	switch kind {
	case KindJoin:
		return 0
	case KindRekey:
		return 1
	case KindRemove, KindUnban, KindPolicy, KindRevokeInvite:
		return 2
	case KindLeave:
		return 3
	default:
		return 4
	}
}

// Project folds records onto a checkpoint and returns the resulting state
// together with the records that changed it.
//
// Every node that holds the same records computes the same membership, because
// the records are applied in an order derived from their contents — timestamp,
// then kind, then the founder's record before a delegated admin's, then id —
// and never in the order they arrived. That is what makes
// concurrent writers safe: there is no head to contend for and nothing to
// repair afterwards.
//
// Records that cannot take effect — unauthorised, superseded, refused by the
// join rule, already true — are ignored rather than rejected, because a peer is
// entitled to send us records we cannot use.
//
// Stored windows are not checked against these rules again on every start:
// change verifiedDomain with them.
func Project(base Checkpoint, records []Record) (State, []Record) {
	state, effective, _ := project(base, records)
	return state, effective
}

// project is Project that also returns the timestamp of the newest effective
// record that took authority away (see applyJudged), or 0 when none did. That
// is the point a seal has to cover (see Group.SealDue).
func project(base Checkpoint, records []Record) (State, []Record, int64) {
	state := stateFrom(base)
	ordered := orderForProjection(base, records)
	effective := make([]Record, 0, len(ordered))
	var reducedAt int64
	for _, rec := range ordered {
		applied, reduced := applyJudged(&state, rec)
		if applied {
			effective = append(effective, rec)
			if reduced {
				reducedAt = rec.Timestamp
			}
		}
	}
	return state, effective, reducedAt
}

// orderForProjection deduplicates records, drops anything base already
// accounts for, and sorts the rest into the order they are projected in. A
// record at or before the checkpoint's timestamp is inside it; applying it
// again is exactly what would let a discarded change come back.
func orderForProjection(base Checkpoint, records []Record) []Record {
	seen := make(map[entmoot.RosterEntryID]struct{}, len(records))
	ordered := make([]Record, 0, len(records))
	for _, rec := range records {
		if rec.GroupID != base.GroupID || coveredBy(base, rec) {
			continue
		}
		if _, duplicate := seen[rec.ID]; duplicate {
			continue
		}
		seen[rec.ID] = struct{}{}
		ordered = append(ordered, rec)
	}
	founderID, founderErr := entmoot.ResolvedMemberID(base.Founder)
	sort.Slice(ordered, func(i, j int) bool {
		left, right := ordered[i], ordered[j]
		if left.Timestamp != right.Timestamp {
			return left.Timestamp < right.Timestamp
		}
		if leftRank, rightRank := kindRank(left.Kind), kindRank(right.Kind); leftRank != rightRank {
			return leftRank < rightRank
		}
		if founderErr == nil {
			// Within one instant and one kind, the founder's decision is read
			// before a delegated admin's.
			leftFounder, rightFounder := actorIs(left, founderID), actorIs(right, founderID)
			if leftFounder != rightFounder {
				return leftFounder
			}
		}
		return bytes.Compare(left.ID[:], right.ID[:]) < 0
	})
	return ordered
}

// chainCheckpoint is a checkpoint on the canonical chain with the index of
// the members it lists.
type chainCheckpoint struct {
	Checkpoint
	members map[entmoot.MemberID]entmoot.NodeInfo
}

// endingNote is a record trackEndings noted, with the Sequence of the
// checkpoint whose segment it was applied in.
type endingNote struct {
	Record
	segment uint64
}

// membershipEndings is what trackEndings notes about how memberships ended,
// for Group.RemovedAt. Every note carries the sequence of the checkpoint its
// record was projected from, so the one pass answers for a projection begun
// at any checkpoint on the chain: a note made from checkpoint k or a later
// one is a note a projection from checkpoint k makes too.
type membershipEndings struct {
	// ended is, for each member the records took out of the group - by a
	// removal, a ban, a leave or a rekey - the effective record that ended
	// its latest membership, kept if it was readmitted since.
	ended map[entmoot.MemberID]endingNote
	// removedAfter lists, oldest first, for each id while it is not a member,
	// the removals or bans of it whose signer could remove it at that point
	// in the order: the removals that would have ended the membership had a
	// leave or rekey, perhaps dated earlier by the member itself, not ended
	// it first. Readmission - a join or a rekey onto the id - clears the list.
	// A removal that ended the membership is in ended instead.
	removedAfter map[entmoot.MemberID][]endingNote
	// from is the sequence of the checkpoint the pass began at: notes say
	// nothing about what happened before it.
	from uint64
}

// endedBy reports the record that ended id's latest membership, if a
// projection from the checkpoint with sequence from would have met it.
func (e *membershipEndings) endedBy(id entmoot.MemberID, from uint64) (Record, bool) {
	note, ok := e.ended[id]
	if !ok || note.segment < from {
		return Record{}, false
	}
	return note.Record, true
}

// removedSince reports the earliest removal of id since it was last a member
// that a projection from the checkpoint with sequence from would have met.
func (e *membershipEndings) removedSince(id entmoot.MemberID, from uint64) (Record, bool) {
	for _, note := range e.removedAfter[id] {
		if note.segment >= from {
			return note.Record, true
		}
	}
	return Record{}, false
}

// trackEndings projects records along chain, oldest checkpoint first, the
// way the group projects its window from the canonical checkpoint: the
// records a checkpoint does not cover and the next one does are projected
// from that checkpoint's own state, and those the newest does not cover from
// it. Every record is sorted and applied once, so how memberships ended since
// any checkpoint on the chain costs one projection in all, not one for each
// checkpoint asked about. Where a checkpoint's state is what projecting the
// records before it gives - as for every checkpoint this node signed - this
// is exactly a projection from any earlier checkpoint over every record after
// it; where a checkpoint signed elsewhere folded records this node does not
// hold, the records after it are read from what that checkpoint says, as the
// group itself reads them.
func trackEndings(chain []chainCheckpoint, records []Record) *membershipEndings {
	endings := &membershipEndings{
		ended:        make(map[entmoot.MemberID]endingNote),
		removedAfter: make(map[entmoot.MemberID][]endingNote),
	}
	if len(chain) == 0 {
		return endings
	}
	endings.from = chain[0].Sequence
	ordered := orderForProjection(chain[0].Checkpoint, records)
	at := 0
	state := stateFrom(chain[0].Checkpoint)
	for _, rec := range ordered {
		next := at
		for next+1 < len(chain) && !coveredBy(chain[next+1].Checkpoint, rec) {
			next++
		}
		if next != at {
			at = next
			state = stateFrom(chain[at].Checkpoint)
		}
		segment := chain[at].Sequence
		involved := membersIn(state, rec)
		if subject, ok := authorizedRemovalOfNonMember(state, rec); ok {
			endings.removedAfter[subject] = append(endings.removedAfter[subject], endingNote{Record: rec, segment: segment})
		}
		if applied, _ := applyJudged(&state, rec); !applied {
			continue
		}
		for _, id := range involved {
			if _, still := state.Members[id]; !still {
				endings.ended[id] = endingNote{Record: rec, segment: segment}
			}
		}
		// Readmitted - a join, or a rekey onto this id - starts afresh.
		if rec.Kind == KindJoin || rec.Kind == KindRekey {
			for _, id := range recordMemberIDs(rec) {
				if _, member := state.Members[id]; member {
					delete(endings.removedAfter, id)
				}
			}
		}
	}
	return endings
}

// authorizedRemovalOfNonMember reports the subject of rec if rec is a removal
// or ban of somebody not a member in state, signed by an actor that state lets
// remove that subject: the founder, or an admin removing neither the founder
// nor a peer admin. The projection ignores such a removal (or applies only its
// ban), but it shows the group meant the subject out.
func authorizedRemovalOfNonMember(state State, rec Record) (entmoot.MemberID, bool) {
	if rec.Kind != KindRemove {
		return entmoot.MemberID{}, false
	}
	subject, err := rec.SubjectMemberID()
	if err != nil {
		return entmoot.MemberID{}, false
	}
	if _, member := state.Members[subject]; member {
		return entmoot.MemberID{}, false
	}
	actor, err := entmoot.ResolvedMemberID(rec.Actor)
	if err != nil || !(state.IsFounder(actor) || state.CanAdminister(actor)) || !state.MayRemove(actor, subject) {
		return entmoot.MemberID{}, false
	}
	return subject, true
}

// recordMemberIDs lists the record's actor and subject ids.
func recordMemberIDs(rec Record) []entmoot.MemberID {
	var ids []entmoot.MemberID
	if actor, err := entmoot.ResolvedMemberID(rec.Actor); err == nil {
		ids = append(ids, actor)
	}
	if subject, err := rec.SubjectMemberID(); err == nil {
		ids = append(ids, subject)
	}
	return ids
}

// membersIn lists the record's actor and subject that are members in state:
// the only members a record can take out - a removal its subject, a leave or
// a rekey its actor.
func membersIn(state State, rec Record) []entmoot.MemberID {
	var in []entmoot.MemberID
	if actor, err := entmoot.ResolvedMemberID(rec.Actor); err == nil {
		if _, member := state.Members[actor]; member {
			in = append(in, actor)
		}
	}
	if subject, err := rec.SubjectMemberID(); err == nil {
		if _, member := state.Members[subject]; member {
			in = append(in, subject)
		}
	}
	return in
}

// applyJudged applies one record and also reports whether it took authority
// away: it revoked an invite, closed an open group, or left somebody who could
// administer unable to - a demotion, a removal or ban, a departure, a rekey.
//
// Those are the changes a join can slip past by being dated before them. Order
// is by the signer's own timestamp and nothing bounds it from below except a
// checkpoint, so a holder of a revoked invite, or of an invite from an admin
// since demoted, can sign a join dated before the change and every node will
// admit it. A checkpoint dated at or after the change refuses every such
// record as stale, which is why these changes are sealed soon rather than at
// the cadence.
func applyJudged(state *State, rec Record) (applied, reduced bool) {
	switch rec.Kind {
	case KindJoin, KindUnban:
		return applyRecord(state, rec), false
	}
	revoked := len(state.RevokedInvites)
	open := state.Policy.JoinRule == JoinRuleOpen
	var holders []entmoot.MemberID
	for _, admin := range state.Policy.Admins {
		if state.CanAdminister(admin) {
			holders = append(holders, admin)
		}
	}
	if !applyRecord(state, rec) {
		return false, false
	}
	if len(state.RevokedInvites) > revoked || (open && state.Policy.JoinRule != JoinRuleOpen) {
		return true, true
	}
	for _, admin := range holders {
		if !state.CanAdminister(admin) {
			return true, true
		}
	}
	return true, false
}

// coveredBy reports whether a base already accounts for a record. It is the
// ONE staleness rule: Group.Apply refuses exactly what this skips, because a
// record the projection replays but the store refuses (or the reverse) makes
// two nodes holding different subsets of the retired records disagree.
// Invite-use counting is the non-idempotent effect, so a replay there is not
// merely wasteful - it can exhaust an invite that still had uses left.
//
// Older than the timestamp is covered whatever the fold count, which is what
// Checkpoint.Timestamp promises: a checkpoint that folded nothing in still
// succeeds one that did, and its predecessor's records are retired behind it.
// At the timestamp itself the fold count decides. The case that needs it is
// genesis: checkpoint 0 carries its own signing time rather than a record's,
// so a record minted in the same millisecond is not inside it. The clause
// also fires at a later checkpoint whose whole fold was ineffective, and
// there it is harmless: Covered==0 means the fold changed no state, so the
// state such a record is re-judged against is the one it was already judged
// against, and it stays ineffective.
func coveredBy(base Checkpoint, rec Record) bool {
	if rec.Timestamp < base.Timestamp {
		return true
	}
	return rec.Timestamp == base.Timestamp && base.Covered > 0
}

func actorIs(rec Record, id entmoot.MemberID) bool {
	actor, err := entmoot.ResolvedMemberID(rec.Actor)
	return err == nil && actor == id
}

// applyRecord applies one record and reports whether the state changed.
func applyRecord(state *State, rec Record) bool {
	actor, err := entmoot.ResolvedMemberID(rec.Actor)
	if err != nil {
		return false
	}
	switch rec.Kind {
	case KindJoin:
		return admitJoin(state, rec, actor, rec.Subject, nil)
	case KindLeave:
		if _, member := state.Members[actor]; !member {
			return false
		}
		delete(state.Members, actor)
		return true
	case KindRekey:
		subject, err := rec.SubjectMemberID()
		if err != nil {
			return false
		}
		// A rekey only moves an existing membership, and a ban follows the
		// person: a banned member cannot rename its way back in.
		if _, member := state.Members[actor]; !member {
			return false
		}
		if _, banned := state.Banned[actor]; banned {
			return false
		}
		if _, banned := state.Banned[subject]; banned {
			return false
		}
		if _, already := state.Members[subject]; already {
			return false
		}
		delete(state.Members, actor)
		state.Members[subject] = cloneNodeInfo(rec.Subject)
		return true
	case KindRemove, KindUnban, KindPolicy, KindRevokeInvite:
		return applyAuthority(state, rec, actor)
	default:
		return false
	}
}

// applyAuthority applies a record whose effect depends on the actor holding
// authority at this point in the order.
func applyAuthority(state *State, rec Record, actor entmoot.MemberID) bool {
	isFounder := state.IsFounder(actor)
	if !isFounder && !state.CanAdminister(actor) {
		return false
	}
	switch rec.Kind {
	case KindPolicy:
		// Who may act for the founder is the founder's decision alone.
		if !isFounder {
			return false
		}
		policy := rec.Policy.Clone()
		policy.Admins = withoutFounder(SortAdmins(policy.Admins), state)
		state.Policy = policy
		return true
	case KindRemove:
		subject, err := rec.SubjectMemberID()
		if err != nil {
			return false
		}
		if !state.MayRemove(actor, subject) {
			return false
		}
		changed := false
		if _, member := state.Members[subject]; member {
			delete(state.Members, subject)
			changed = true
		}
		if rec.Banned {
			if _, banned := state.Banned[subject]; !banned {
				state.Banned[subject] = struct{}{}
				changed = true
			}
		}
		return changed
	case KindUnban:
		// Lifting a ban is founder-only: an admin that could unban could undo
		// the founder's decision.
		if !isFounder {
			return false
		}
		subject, err := rec.SubjectMemberID()
		if err != nil {
			return false
		}
		if _, banned := state.Banned[subject]; !banned {
			return false
		}
		delete(state.Banned, subject)
		return true
	case KindRevokeInvite:
		if _, revoked := state.RevokedInvites[rec.InviteNonce]; revoked {
			return false
		}
		state.RevokedInvites[rec.InviteNonce] = struct{}{}
		return true
	default:
		return false
	}
}

func withoutFounder(admins []entmoot.MemberID, state *State) []entmoot.MemberID {
	founder, err := entmoot.ResolvedMemberID(state.Founder)
	if err != nil {
		return admins
	}
	out := make([]entmoot.MemberID, 0, len(admins))
	for _, admin := range admins {
		if admin == founder {
			continue
		}
		out = append(out, admin)
	}
	return out
}

// admitJoin decides whether one join takes effect, and applies it.
func admitJoin(state *State, rec Record, subject entmoot.MemberID, info entmoot.NodeInfo, rekeyFrom *entmoot.MemberID) bool {
	if _, banned := state.Banned[subject]; banned {
		return false
	}
	if _, already := state.Members[subject]; already {
		return false
	}
	if state.Policy.JoinRule != JoinRuleOpen {
		if rec.Invite == nil || !inviteAdmits(state, *rec.Invite, rec.Timestamp, subject) {
			return false
		}
	}
	state.Members[subject] = cloneNodeInfo(info)
	if rec.Invite != nil && state.Policy.JoinRule != JoinRuleOpen {
		state.InviteUses[rec.Invite.Nonce]++
	}
	return true
}

// inviteAdmits reports whether an invite still authorises one more join by this
// subject at this time. The invite's group binding and target binding against
// the signed record are already settled by VerifyRecord.
func inviteAdmits(state *State, invite entmoot.BootstrapCapability, atMS int64, subject entmoot.MemberID) bool {
	if _, revoked := state.RevokedInvites[invite.Nonce]; revoked {
		return false
	}
	if err := InviteValidAt(invite, atMS); err != nil {
		return false
	}
	founderID, err := entmoot.ResolvedMemberID(state.Founder)
	if err != nil {
		return false
	}
	inviteFounder, err := entmoot.ResolvedMemberID(invite.Founder)
	if err != nil || inviteFounder != founderID ||
		!bytes.Equal(invite.Founder.EntmootPubKey, state.Founder.EntmootPubKey) {
		return false
	}
	authority := invite.SigningAuthority()
	authorityID, err := entmoot.ResolvedMemberID(authority)
	if err != nil {
		return false
	}
	if authorityID == founderID {
		if !bytes.Equal(state.Founder.EntmootPubKey, authority.EntmootPubKey) {
			return false
		}
	} else {
		// A delegated admin's invite is worth exactly its authority now: once
		// the admin is demoted or removed, its outstanding invites stop
		// working.
		if !state.CanAdminister(authorityID) {
			return false
		}
		member, ok := state.Members[authorityID]
		if !ok || !bytes.Equal(member.EntmootPubKey, authority.EntmootPubKey) {
			return false
		}
	}
	if !invite.IsOpenInvite() {
		target, err := entmoot.MemberIDFromPublicKey(invite.TargetPublicKey)
		if err != nil || target != subject {
			return false
		}
	}
	return state.InviteUses[invite.Nonce] < invite.Uses()
}

// ExplainJoin says why a join would not take effect, so a joiner is told the
// reason instead of just failing.
func ExplainJoin(state State, rec Record) string {
	subject, err := rec.SubjectMemberID()
	if err != nil {
		return "the join record names an invalid identity"
	}
	if _, banned := state.Banned[subject]; banned {
		return "this identity is banned from the group"
	}
	if _, member := state.Members[subject]; member {
		return ""
	}
	if state.Policy.JoinRule == JoinRuleOpen {
		return "the group is open but the join was not applied"
	}
	if rec.Invite == nil {
		return "the group requires an invite and the join carried none"
	}
	invite := *rec.Invite
	if _, revoked := state.RevokedInvites[invite.Nonce]; revoked {
		return "the invite was revoked"
	}
	if err := InviteValidAt(invite, rec.Timestamp); err != nil {
		return "the invite is outside its validity window"
	}
	founderID, err := entmoot.ResolvedMemberID(state.Founder)
	if err != nil {
		return "the group state carries no usable founder"
	}
	if inviteFounder, err := entmoot.ResolvedMemberID(invite.Founder); err != nil || inviteFounder != founderID {
		return "the invite names a different founder than this group"
	}
	authorityID, err := entmoot.ResolvedMemberID(invite.SigningAuthority())
	if err != nil {
		return "the invite issuer identity is incomplete"
	}
	if authorityID != founderID && !state.CanAdminister(authorityID) {
		return "the invite issuer may no longer administer this group"
	}
	if !invite.IsOpenInvite() {
		if target, err := entmoot.MemberIDFromPublicKey(invite.TargetPublicKey); err != nil || target != subject {
			return "the invite is bound to a different identity"
		}
	}
	if state.InviteUses[invite.Nonce] >= invite.Uses() {
		return "the invite has no uses left"
	}
	return "the join was not applied"
}
