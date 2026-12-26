package membership

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/canonical"
	"entmoot/pkg/entmoot/keystore"
)

// A window is the time between two neighbouring checkpoints on the canonical
// chain, named by the checkpoint that closes it. Where in it a member joined or
// left is in its records only, and a node that joined the group later is not
// served those: checkpoints replaced them. MemberAt then has to answer not a
// member for everybody who moved in that window, and the messages they sent
// before its end stay refused.
//
// So the founder's node signs the list of each window's records, and a node
// that lacks them can take them from any peer that has the list. Without that
// signature the records prove nothing: a checkpoint commits to the membership
// they lead to and to their number, not to which they are, and anybody can sign
// a join or a leave of its own with an old date. Apply refuses such a record as
// stale; only a node that was there can say which ones came in time.

const windowDomain = "entmoot/membership-window/v1\x00"

// SignedWindow is the records that changed the group in one window, in the
// order of their timestamps and ids, with the founder's signature over the
// list.
type SignedWindow struct {
	Records   []Record `json:"records"`
	Signature []byte   `json:"signature"`
}

// windowSigningBytes is what the founder signs: the group, the checkpoint that
// closes the window, and the ids of its records.
func windowSigningBytes(groupID entmoot.GroupID, closing entmoot.RosterEntryID, records []Record) ([]byte, error) {
	ids := make([]entmoot.RosterEntryID, len(records))
	for i, rec := range records {
		ids[i] = rec.ID
	}
	encoded, err := canonical.Encode(struct {
		GroupID    entmoot.GroupID         `json:"group_id"`
		Checkpoint entmoot.RosterEntryID   `json:"checkpoint"`
		Records    []entmoot.RosterEntryID `json:"records"`
	}{groupID, closing, ids})
	if err != nil {
		return nil, fmt.Errorf("membership: encode window: %w", err)
	}
	return append([]byte(windowDomain), encoded...), nil
}

// ClosedWindows lists, oldest first, the checkpoints that close a window on the
// canonical chain in which the group changed.
func (g *Group) ClosedWindows() []Checkpoint {
	g.mu.RLock()
	defer g.mu.RUnlock()
	var out []Checkpoint
	next := g.checkpoints[g.canonicalID]
	for range g.checkpoints {
		base, ok := g.checkpoints[next.Previous]
		if !ok {
			break
		}
		if next.Covered > 0 {
			out = append(out, next)
		}
		next = base
	}
	slices.Reverse(out)
	return out
}

// HoldsWindow reports whether this node can place members in the window that
// closing ends: it has the founder's list, or its own records reproduce the
// checkpoint. The latter takes tens of milliseconds in a group of thousands, so
// it is asked about one window at a time, and the answer is worth keeping: a
// window that is complete stays so.
func (g *Group) HoldsWindow(closing entmoot.RosterEntryID) bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if _, ok := g.windows[closing]; ok {
		return true
	}
	base, next, ok := g.windowBoundsLocked(closing)
	if !ok {
		return false
	}
	_, complete := windowReproduces(base, next, g.windowLocked(base, next.Timestamp))
	return complete
}

// SignedWindow returns the founder's list for the window that closing ends.
func (g *Group) SignedWindow(closing entmoot.RosterEntryID) (SignedWindow, bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	window, ok := g.windows[closing]
	return window, ok
}

// SignWindow signs the list for the window that closing ends, from the records
// this node holds. Only the founder's node may, and only for a window it holds
// completely; it reports false for one it does not.
func (g *Group) SignWindow(identity *keystore.Identity, closing entmoot.RosterEntryID) (bool, error) {
	g.mu.RLock()
	base, next, ok := g.windowBoundsLocked(closing)
	var held []Record
	if ok {
		held = g.windowLocked(base, next.Timestamp)
	}
	g.mu.RUnlock()
	if !ok || !bytes.Equal(identity.PublicKey, next.Founder.EntmootPubKey) {
		return false, fmt.Errorf("%w: only the founder signs a window of its group", ErrNotAuthorised)
	}
	effective, complete := windowReproduces(base, next, held)
	if !complete {
		return false, nil
	}
	records := make([]Record, 0, len(effective))
	for _, rec := range effective {
		records = append(records, cloneRecord(rec))
	}
	slices.SortFunc(records, compareRecords)
	payload, err := windowSigningBytes(g.groupID, closing, records)
	if err != nil {
		return false, err
	}
	return true, g.keepWindow(closing, SignedWindow{Records: records, Signature: identity.Sign(payload)})
}

// FillWindow keeps a list and its records that a peer served for the window
// that closing ends, once the founder's signature on it verifies.
//
// They are kept apart from the records this node holds itself. Those may
// include some the group's chain left out, such as a join accepted while this
// node was cut off.
func (g *Group) FillWindow(closing entmoot.RosterEntryID, window SignedWindow) error {
	g.mu.RLock()
	err := g.verifyWindowLocked(closing, window)
	g.mu.RUnlock()
	if err != nil {
		return err
	}
	return g.keepWindow(closing, window)
}

func (g *Group) verifyWindowLocked(closing entmoot.RosterEntryID, window SignedWindow) error {
	base, next, ok := g.windowBoundsLocked(closing)
	if !ok {
		return fmt.Errorf("%w: this node does not hold the checkpoints of the window", entmoot.ErrRosterReject)
	}
	payload, err := windowSigningBytes(g.groupID, closing, window.Records)
	if err != nil {
		return err
	}
	if !keystore.Verify(next.Founder.EntmootPubKey, payload, window.Signature) {
		return fmt.Errorf("%w: the founder did not sign this window", entmoot.ErrSigInvalid)
	}
	for _, rec := range window.Records {
		if err := VerifyRecord(rec); err != nil {
			return err
		}
		if rec.GroupID != g.groupID || rec.Timestamp > next.Timestamp || coveredBy(base, rec) {
			return fmt.Errorf("%w: record %s is outside the window", entmoot.ErrRosterReject, rec.ID.String())
		}
	}
	if effective, ok := windowReproduces(base, next, window.Records); !ok || len(effective) != len(window.Records) {
		return fmt.Errorf("%w: %d records do not lead to checkpoint %d, which covers %d",
			entmoot.ErrRosterReject, len(window.Records), next.Sequence, next.Covered)
	}
	return nil
}

func (g *Group) keepWindow(closing entmoot.RosterEntryID, window SignedWindow) error {
	encoded, err := json.Marshal(window)
	if err != nil {
		return fmt.Errorf("membership: encode window: %w", err)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, err := g.db.ExecContext(context.Background(), `
		INSERT INTO membership_windows (checkpoint_id, group_id, window) VALUES (?, ?, ?)
		ON CONFLICT(checkpoint_id) DO UPDATE SET window = excluded.window;`, closing[:], g.groupID[:], encoded,
	); err != nil {
		return fmt.Errorf("membership: store window: %w", err)
	}
	g.windows[closing] = window
	return nil
}

func (g *Group) windowBoundsLocked(closing entmoot.RosterEntryID) (base, next Checkpoint, ok bool) {
	if next, ok = g.checkpoints[closing]; !ok {
		return base, next, false
	}
	base, ok = g.checkpoints[next.Previous]
	return base, next, ok
}

// windowReproduces returns the effective ones among records, and whether they
// reproduce next: the same membership from the same number of effective
// records. A node's own records do only when none is missing, since Apply took
// each of them in time; a set missing a leave would place the member in the
// group past it.
func windowReproduces(base, next Checkpoint, records []Record) ([]Record, bool) {
	state, effective := Project(base, records)
	return effective, uint64(len(effective)) == next.Covered && sameMembership(state, stateFrom(next))
}

func compareRecords(a, b Record) int {
	if a.Timestamp != b.Timestamp {
		if a.Timestamp < b.Timestamp {
			return -1
		}
		return 1
	}
	return bytes.Compare(a.ID[:], b.ID[:])
}

func loadWindows(ctx context.Context, db *sql.DB, groupID entmoot.GroupID) (map[entmoot.RosterEntryID]SignedWindow, error) {
	rows, err := db.QueryContext(ctx,
		`SELECT checkpoint_id, window FROM membership_windows WHERE group_id = ?;`, groupID[:])
	if err != nil {
		return nil, fmt.Errorf("membership: read windows: %w", err)
	}
	defer rows.Close()
	out := make(map[entmoot.RosterEntryID]SignedWindow)
	for rows.Next() {
		var id, raw []byte
		if err := rows.Scan(&id, &raw); err != nil {
			return nil, fmt.Errorf("membership: scan window: %w", err)
		}
		var closing entmoot.RosterEntryID
		var window SignedWindow
		if err := json.Unmarshal(raw, &window); err != nil || copy(closing[:], id) != len(id) {
			return nil, fmt.Errorf("membership: stored window %x is malformed: %v", id, err)
		}
		out[closing] = window
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("membership: iterate windows: %w", err)
	}
	return out, nil
}
