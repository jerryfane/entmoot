package membership

import (
	"bytes"

	"entmoot/pkg/entmoot"
)

// CheckpointDelta is a checkpoint without the members it shares with the one
// before it. A checkpoint names every member, so in a large group it outgrows
// any answer a peer can give; its delta grows only with how many moved. It
// needs no trust: the checkpoint rebuilt from it carries the signature over the
// complete membership, and is verified like one that was sent whole.
type CheckpointDelta struct {
	// Checkpoint is complete except for Members, which holds those that are
	// new or changed since the previous checkpoint.
	Checkpoint Checkpoint `json:"checkpoint"`
	// Removed are the members of the previous checkpoint that are gone.
	Removed []entmoot.MemberID `json:"removed,omitempty"`
}

func diffCheckpoint(previous, next Checkpoint) CheckpointDelta {
	delta := CheckpointDelta{Checkpoint: next}
	delta.Checkpoint.Members = nil
	before := previous.Members
	for _, member := range next.Members {
		id := memberIDOf(member)
		unchanged := false
		for len(before) > 0 {
			beforeID := memberIDOf(before[0])
			order := bytes.Compare(beforeID[:], id[:])
			if order > 0 {
				break
			}
			if order < 0 {
				delta.Removed = append(delta.Removed, beforeID)
			} else {
				unchanged = sameMember(before[0], member)
			}
			before = before[1:]
		}
		if !unchanged {
			delta.Checkpoint.Members = append(delta.Checkpoint.Members, member)
		}
	}
	for _, member := range before {
		delta.Removed = append(delta.Removed, memberIDOf(member))
	}
	return delta
}

// onto rebuilds the checkpoint. The result is unverified, and shares memory
// with both.
func (d CheckpointDelta) onto(previous Checkpoint) Checkpoint {
	removed := make(map[entmoot.MemberID]struct{}, len(d.Removed))
	for _, id := range d.Removed {
		removed[id] = struct{}{}
	}
	moved := d.Checkpoint.Members
	members := make([]entmoot.NodeInfo, 0, len(previous.Members)+len(moved))
	for _, member := range previous.Members {
		id := memberIDOf(member)
		replaced := false
		for len(moved) > 0 && !replaced {
			movedID := memberIDOf(moved[0])
			order := bytes.Compare(movedID[:], id[:])
			if order > 0 {
				break
			}
			replaced = order == 0
			members = append(members, moved[0])
			moved = moved[1:]
		}
		if _, gone := removed[id]; !gone && !replaced {
			members = append(members, member)
		}
	}
	d.Checkpoint.Members = append(members, moved...)
	return d.Checkpoint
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

func sameMember(a, b entmoot.NodeInfo) bool {
	return a.PilotNodeID == b.PilotNodeID && a.PeerID == b.PeerID && (a.MemberID == nil) == (b.MemberID == nil) &&
		bytes.Equal(a.EntmootPubKey, b.EntmootPubKey)
}

// CheckpointDeltasSince returns the first limit of CheckpointsSince without the
// one the caller has, and whether there are more. They come as deltas, except
// those whose previous checkpoint this node does not hold; these are the oldest,
// so a caller applies them first.
func (g *Group) CheckpointDeltasSince(sequence uint64, have entmoot.RosterEntryID, limit int) (whole []Checkpoint, deltas []CheckpointDelta, more bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	for _, cp := range g.checkpointsSinceLocked(sequence) {
		if cp.ID == have {
			continue
		}
		if len(whole)+len(deltas) == limit {
			return whole, deltas, true
		}
		if previous, ok := g.checkpoints[cp.Previous]; ok {
			deltas = append(deltas, diffCheckpoint(previous, cp))
		} else {
			whole = append(whole, cp)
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
