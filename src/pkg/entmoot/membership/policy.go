package membership

import (
	"bytes"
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

// policyOverruledLocked reports whether cp, which follows previous and which
// the founder did not sign, seals another policy than the founder's newest
// checkpoint dated between the two. That checkpoint is the founder's word on
// the policy for a node that never held the record behind it. Only a founder
// record that is newer still outweighs it.
//
// It is asked when a branch is chosen, not when a checkpoint arrives, so that
// the order of arrival cannot matter.
func (g *Group) policyOverruledLocked(cp, previous Checkpoint) bool {
	if founderSigned(cp) {
		return false
	}
	var newest Checkpoint
	found := false
	for _, held := range g.checkpoints {
		if held.Timestamp > previous.Timestamp && held.Timestamp <= cp.Timestamp && founderSigned(held) &&
			(!found || checkpointBeats(held, newest)) {
			newest, found = held, true
		}
	}
	return found && !samePolicy(newest.Policy, cp.Policy) &&
		(cp.FounderPolicy == nil || coveredBy(newest, *cp.FounderPolicy))
}

// founderBuiltOnLocked reports whether the founder signed a checkpoint that
// descends from cp, which the founder did not sign, and so took cp over. Any
// such checkpoint counts, also when an admin's sibling of it wins.
func (g *Group) founderBuiltOnLocked(cp Checkpoint) bool {
	for _, held := range g.checkpoints {
		if held.Sequence > cp.Sequence && founderSigned(held) && g.onChainLocked(cp, held) {
			return true
		}
	}
	return false
}
