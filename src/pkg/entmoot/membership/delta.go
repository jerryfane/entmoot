package membership

import (
	"bytes"
	"reflect"

	"entmoot/pkg/entmoot"
)

// CheckpointDelta is a checkpoint without what its lists share with those of
// the one before it. A checkpoint names every member, so in a large group it
// outgrows any answer a peer can give; its delta grows only with how much
// changed. It needs no trust: the checkpoint rebuilt from it carries the
// signature over the complete lists, and is verified like one that was sent
// whole.
type CheckpointDelta struct {
	// Checkpoint is complete except for Members, Banned, RevokedInvites and
	// InviteUses, which hold what is new or changed since the previous one.
	Checkpoint Checkpoint `json:"checkpoint"`
	// Removed is what the previous checkpoint lists and this one does not.
	Removed RemovedEntries `json:"removed"`
}

// RemovedEntries names entries of a checkpoint's lists by what they are sorted
// by.
type RemovedEntries struct {
	Members        []entmoot.MemberID `json:"members,omitempty"`
	Banned         []entmoot.MemberID `json:"banned,omitempty"`
	RevokedInvites [][32]byte         `json:"revoked_invites,omitempty"`
	InviteUses     [][32]byte         `json:"invite_uses,omitempty"`
}

func diffCheckpoint(previous, next Checkpoint) CheckpointDelta {
	delta := CheckpointDelta{Checkpoint: next}
	cp, gone := &delta.Checkpoint, &delta.Removed
	cp.Members, gone.Members = diffSorted(previous.Members, next.Members, memberIDOf)
	cp.Banned, gone.Banned = diffSorted(previous.Banned, next.Banned, bannedKey)
	cp.RevokedInvites, gone.RevokedInvites = diffSorted(previous.RevokedInvites, next.RevokedInvites, inviteKey)
	cp.InviteUses, gone.InviteUses = diffSorted(previous.InviteUses, next.InviteUses, inviteUseKey)
	return delta
}

// onto rebuilds the checkpoint. The result is unverified, and shares memory
// with both.
func (d CheckpointDelta) onto(previous Checkpoint) Checkpoint {
	cp := d.Checkpoint
	cp.Members = mergeSorted(previous.Members, cp.Members, d.Removed.Members, memberIDOf)
	cp.Banned = mergeSorted(previous.Banned, cp.Banned, d.Removed.Banned, bannedKey)
	cp.RevokedInvites = mergeSorted(previous.RevokedInvites, cp.RevokedInvites, d.Removed.RevokedInvites, inviteKey)
	cp.InviteUses = mergeSorted(previous.InviteUses, cp.InviteUses, d.Removed.InviteUses, inviteUseKey)
	return cp
}

func bannedKey(id entmoot.MemberID) entmoot.MemberID { return id }
func inviteKey(nonce [32]byte) [32]byte              { return nonce }
func inviteUseKey(use InviteUse) [32]byte            { return use.Nonce }

// diffSorted compares two lists sorted by key: what after has new or changed,
// and the keys only before has.
func diffSorted[T any, K ~[32]byte](before, after []T, key func(T) K) (changed []T, removed []K) {
	for _, entry := range after {
		at := key(entry)
		unchanged := false
		for len(before) > 0 {
			beforeKey := key(before[0])
			order := compareKeys(beforeKey, at)
			if order > 0 {
				break
			}
			if order < 0 {
				removed = append(removed, beforeKey)
			} else {
				unchanged = reflect.DeepEqual(before[0], entry)
			}
			before = before[1:]
		}
		if !unchanged {
			changed = append(changed, entry)
		}
	}
	for _, entry := range before {
		removed = append(removed, key(entry))
	}
	return changed, removed
}

func compareKeys[K ~[32]byte](a, b K) int {
	left, right := [32]byte(a), [32]byte(b)
	return bytes.Compare(left[:], right[:])
}

// mergeSorted undoes diffSorted.
func mergeSorted[T any, K ~[32]byte](before, changed []T, removed []K, key func(T) K) []T {
	if len(changed) == 0 && len(removed) == 0 {
		return before
	}
	gone := make(map[K]struct{}, len(removed))
	for _, k := range removed {
		gone[k] = struct{}{}
	}
	out := make([]T, 0, len(before)+len(changed))
	for _, entry := range before {
		at := key(entry)
		replaced := false
		for len(changed) > 0 && !replaced {
			order := compareKeys(key(changed[0]), at)
			if order > 0 {
				break
			}
			replaced = order == 0
			out = append(out, changed[0])
			changed = changed[1:]
		}
		if _, dropped := gone[at]; !dropped && !replaced {
			out = append(out, entry)
		}
	}
	return append(out, changed...)
}

// memberIDOf is entmoot.ResolvedMemberID without checking that the id belongs
// to the key: for members of a verified checkpoint, or of one that is verified
// next.
func memberIDOf(member entmoot.NodeInfo) entmoot.MemberID {
	if member.MemberID != nil {
		return *member.MemberID
	}
	id, _ := entmoot.MemberIDFromPublicKey(member.EntmootPubKey)
	return id
}

// CheckpointPage returns the first limit of CheckpointsSince without the one
// the caller has, and whether there are more. With asDeltas they come as deltas,
// except those whose previous checkpoint this node does not hold; these are the
// oldest, so a caller applies them first.
func (g *Group) CheckpointPage(sequence uint64, have entmoot.RosterEntryID, limit int, asDeltas bool) (whole []Checkpoint, deltas []CheckpointDelta, more bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	for _, cp := range g.checkpointsSinceLocked(sequence) {
		if cp.ID == have {
			continue
		}
		if len(whole)+len(deltas) == limit {
			return whole, deltas, true
		}
		if previous, ok := g.checkpoints[cp.Previous]; ok && asDeltas {
			deltas = append(deltas, diffCheckpoint(previous, cp))
		} else {
			whole = append(whole, cloneCheckpoint(cp))
		}
	}
	return whole, deltas, false
}

// ApplyCheckpointDelta is ApplyCheckpoint for a delta.
func (g *Group) ApplyCheckpointDelta(delta CheckpointDelta) (bool, error) {
	g.mu.RLock()
	_, exists := g.checkpoints[delta.Checkpoint.ID]
	previous, ok := g.checkpoints[delta.Checkpoint.Previous]
	g.mu.RUnlock()
	if exists {
		return false, nil
	}
	if !ok {
		return false, ErrUnknownPrevious
	}
	return g.ApplyCheckpoint(delta.onto(previous))
}
