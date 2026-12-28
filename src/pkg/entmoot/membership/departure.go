package membership

import (
	"bytes"
	"fmt"
	"slices"

	"entmoot/pkg/entmoot"
)

// Only the founder can end its own membership or ban itself (see
// State.MayRemove). A checkpoint that somebody else signed and that does either
// therefore carries the founder's own record of it, in FounderDeparture. The
// proof travels with the checkpoint because a node that was away, or that joined
// since, does not hold the record and can no longer get it.

// founderChange reports what cp does to the founder that previous did not.
func founderChange(previous, cp Checkpoint) (dropped, banned bool) {
	founder := memberIDOf(cp.Founder)
	_, was := previous.member(founder)
	_, is := cp.member(founder)
	return was && !is, slices.Contains(cp.Banned, founder) && !slices.Contains(previous.Banned, founder)
}

// departsFounder reports whether rec is the founder ending its own membership.
func departsFounder(rec Record, founder entmoot.NodeInfo) bool {
	if !bytes.Equal(rec.Actor.EntmootPubKey, founder.EntmootPubKey) {
		return false
	}
	switch rec.Kind {
	case KindLeave, KindRekey:
		return true
	case KindRemove:
		subject, err := rec.SubjectMemberID()
		return err == nil && subject == memberIDOf(founder)
	default:
		return false
	}
}

// founderDeparture picks the proof among the records a checkpoint folds in: the
// founder's ban of itself if there is one, since that proves both changes.
func founderDeparture(founder entmoot.NodeInfo, effective []Record) *Record {
	var proof *Record
	for i := range effective {
		if departsFounder(effective[i], founder) && (proof == nil || !proof.Banned) {
			proof = &effective[i]
		}
	}
	if proof == nil {
		return nil
	}
	rec := cloneRecord(*proof)
	return &rec
}

// verifyFounderDeparture checks the proof a checkpoint carries, as far as that
// does not depend on the checkpoint before it.
func verifyFounderDeparture(cp Checkpoint) error {
	rec := cp.FounderDeparture
	if rec == nil {
		return nil
	}
	if err := VerifyRecord(*rec); err != nil {
		return fmt.Errorf("founder departure: %w", err)
	}
	if rec.GroupID != cp.GroupID || rec.Timestamp > cp.Timestamp || !departsFounder(*rec, cp.Founder) {
		return fmt.Errorf("%w: the founder departure is not one this checkpoint can cover", entmoot.ErrRosterReject)
	}
	return nil
}

// verifyFounderDeparted refuses a checkpoint the founder did not sign that drops
// or bans the founder without its own word for it. A departure from before
// previous proves nothing: previous lists the founder because it came back.
func verifyFounderDeparted(cp, previous Checkpoint) error {
	if founderSigned(cp) {
		return nil
	}
	dropped, banned := founderChange(previous, cp)
	if !dropped && !banned {
		return nil
	}
	rec := cp.FounderDeparture
	if rec == nil || coveredBy(previous, *rec) || (banned && !rec.Banned) {
		return fmt.Errorf("%w: checkpoint %d removes the founder without the founder's own record", ErrNotAuthorised, cp.Sequence)
	}
	return nil
}
