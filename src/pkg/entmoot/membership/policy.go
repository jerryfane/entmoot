package membership

import (
	"bytes"
	"cmp"
	"fmt"
	"slices"

	"entmoot/pkg/entmoot"
)

// Only the founder decides the group's policy. A checkpoint that somebody else
// signed over a window with a policy change therefore carries the founder's own
// record of the policy it seals, in FounderPolicy: every node can check that
// against the checkpoint before it, also one that never saw the record.

// policyOf is the policy a policy record puts in force: the founder is never
// one of its own delegated admins.
func policyOf(rec Record, founder entmoot.MemberID) Policy {
	policy := rec.Policy.Clone()
	policy.Admins = slices.DeleteFunc(SortAdmins(policy.Admins), func(admin entmoot.MemberID) bool {
		return admin == founder
	})
	return policy
}

// founderPolicy is the record of the newest policy among the records a
// projection found effective, in its order, or nil. Only the founder's policy
// records take effect.
func founderPolicy(effective []Record) *Record {
	for i := len(effective) - 1; i >= 0; i-- {
		if effective[i].Kind == KindPolicy {
			rec := cloneRecord(effective[i])
			return &rec
		}
	}
	return nil
}

// verifyFounderPolicy checks the policy record a checkpoint carries, as far as
// that does not depend on the checkpoint before it.
func verifyFounderPolicy(cp Checkpoint) error {
	rec := cp.FounderPolicy
	if rec == nil {
		return nil
	}
	if err := VerifyRecord(*rec); err != nil {
		return fmt.Errorf("founder policy: %w", err)
	}
	if rec.GroupID != cp.GroupID || rec.Kind != KindPolicy || !coveredBy(cp, *rec) ||
		!bytes.Equal(rec.Actor.EntmootPubKey, cp.Founder.EntmootPubKey) ||
		!samePolicy(policyOf(*rec, memberIDOf(cp.Founder)), cp.Policy) {
		return fmt.Errorf("%w: the founder policy is not the one this checkpoint seals", entmoot.ErrRosterReject)
	}
	return nil
}

// verifyPolicyFromFounder refuses a checkpoint the founder did not sign that
// changes the policy without the founder's record of it. A record from before
// previous proves nothing: previous already settled what it decided. A signer
// the founder's new policy no longer lists may not sign it either; it could
// otherwise keep replacing the checkpoint that demotes it.
func verifyPolicyFromFounder(cp, previous Checkpoint) error {
	if founderSigned(cp) || samePolicy(previous.Policy, cp.Policy) {
		return nil
	}
	if cp.FounderPolicy == nil || coveredBy(previous, *cp.FounderPolicy) {
		return fmt.Errorf("%w: checkpoint %d changes the policy without the founder's own record", ErrNotAuthorised, cp.Sequence)
	}
	if !cp.Policy.HasAdmin(memberIDOf(cp.Signer)) {
		return fmt.Errorf("%w: checkpoint %d is signed by an admin its policy removes", ErrNotAuthorised, cp.Sequence)
	}
	return nil
}

// retiredRecord places one record of Group.history in time.
type retiredRecord struct {
	timestamp int64
	id        entmoot.RosterEntryID
}

// retireLocked moves records into history. retired stays sorted by time, so a
// window is found without walking everything the group ever retired; a
// checkpoint retires what is newer than the last one did, so sorting again is
// the exception.
func (g *Group) retireLocked(records []Record) {
	for _, rec := range records {
		if _, held := g.history[rec.ID]; !held {
			g.retired = append(g.retired, retiredRecord{rec.Timestamp, rec.ID})
		}
		g.history[rec.ID] = rec
	}
	byTime := func(left, right retiredRecord) int { return cmp.Compare(left.timestamp, right.timestamp) }
	if !slices.IsSortedFunc(g.retired[max(0, len(g.retired)-len(records)-1):], byTime) {
		slices.SortFunc(g.retired, byTime)
	}
}

// retiredBetweenLocked returns the retired records dated from first to last,
// both included.
func (g *Group) retiredBetweenLocked(first, last int64) []Record {
	from, _ := slices.BinarySearchFunc(g.retired, first, func(entry retiredRecord, at int64) int {
		return cmp.Compare(entry.timestamp, at)
	})
	var out []Record
	for _, entry := range g.retired[from:] {
		if entry.timestamp > last {
			break
		}
		out = append(out, g.history[entry.id])
	}
	return out
}
