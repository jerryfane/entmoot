package membership

import (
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

// provesDeparture reports whether rec, applied to previous alone, drops and
// bans the founder as claimed. The projection decides, so only the founder's
// own record does it, and one that previous already covers does nothing. A
// rekey to an identity that only became free after previous does nothing
// either: just the founder can sign that checkpoint.
func provesDeparture(previous Checkpoint, rec Record, dropped, banned bool) bool {
	state, _ := Project(previous, []Record{rec})
	founder := memberIDOf(previous.Founder)
	_, member := state.Members[founder]
	_, barred := state.Banned[founder]
	return !(dropped && member) && !(banned && !barred)
}

// founderDeparture picks the proof among the records a checkpoint after
// previous folds in, or nil when none of them is one on its own.
func founderDeparture(previous Checkpoint, effective []Record, dropped, banned bool) *Record {
	for _, rec := range effective {
		if actorIs(rec, memberIDOf(previous.Founder)) && provesDeparture(previous, rec, dropped, banned) {
			proof := cloneRecord(rec)
			return &proof
		}
	}
	return nil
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
	if rec.GroupID != cp.GroupID || !coveredBy(cp, *rec) {
		return fmt.Errorf("%w: the founder departure is not one this checkpoint can cover", entmoot.ErrRosterReject)
	}
	return nil
}

// verifyFounderDeparted refuses a checkpoint the founder did not sign that drops
// or bans the founder without its own word for it. A departure from before
// previous proves nothing: previous lists the founder because it came back.
//
// A checkpoint that needs no proof may not carry one, so that no record goes
// along unjudged.
func verifyFounderDeparted(cp, previous Checkpoint) error {
	dropped, banned := founderChange(previous, cp)
	if founderSigned(cp) || !dropped && !banned {
		if cp.FounderDeparture != nil {
			return fmt.Errorf("%w: checkpoint %d carries a founder departure it does not need", entmoot.ErrRosterReject, cp.Sequence)
		}
		return nil
	}
	if cp.FounderDeparture == nil || !provesDeparture(previous, *cp.FounderDeparture, dropped, banned) {
		return fmt.Errorf("%w: checkpoint %d removes the founder without the founder's own record", ErrNotAuthorised, cp.Sequence)
	}
	return nil
}
