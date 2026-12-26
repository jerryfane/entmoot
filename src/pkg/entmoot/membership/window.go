package membership

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"
	"sort"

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
// So the node that signs a checkpoint also signs the list of the records it
// folded in, and every node takes that list from any peer that has it. Without
// the signature the records prove nothing: a checkpoint commits to the
// membership they lead to and to their number, not to which they are, and
// anybody can sign a join or a leave of its own with an old date. Not even the
// founder can vouch for a checkpoint an admin signed: the record it holds may
// not be the one the admin folded in, even if both have the same effect.

const windowDomain = "entmoot/membership-window/v1\x00"

// SignedWindow is the records that changed the group in one window, in the
// order of their timestamps and ids, with the signature of the checkpoint's
// signer over the list.
type SignedWindow struct {
	Records   []Record `json:"records"`
	Signature []byte   `json:"signature"`
}

// windowSigningBytes is what is signed: the group, the checkpoint that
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

// SignedWindow returns the signed list for the window that closing ends.
func (g *Group) SignedWindow(closing entmoot.RosterEntryID) (SignedWindow, bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	window, ok := g.windows[closing]
	return window, ok
}

// SignWindow signs the list for the window that closing ends, from the records
// this node holds. Signing a checkpoint signs its window too, so this is for
// checkpoints signed by older versions. Only the signer of the checkpoint may:
// it has the records it folded in. It reports false when what it holds does not
// lead to the checkpoint.
func (g *Group) SignWindow(identity *keystore.Identity, closing entmoot.RosterEntryID) (bool, error) {
	g.mu.RLock()
	base, next, ok := g.windowBoundsLocked(closing)
	var held []Record
	if ok {
		held = g.windowLocked(base, next.Timestamp)
	}
	g.mu.RUnlock()
	if !ok || !bytes.Equal(identity.PublicKey, next.Signer.EntmootPubKey) {
		return false, fmt.Errorf("%w: only the signer of a checkpoint signs its window", ErrNotAuthorised)
	}
	effective, complete := windowReproduces(base, next, held)
	if !complete {
		return false, nil
	}
	return true, g.signWindow(identity, closing, effective)
}

func (g *Group) signWindow(identity *keystore.Identity, closing entmoot.RosterEntryID, effective []Record) error {
	records := make([]Record, 0, len(effective))
	for _, rec := range effective {
		records = append(records, cloneRecord(rec))
	}
	sortRecords(records)
	payload, err := windowSigningBytes(g.groupID, closing, records)
	if err != nil {
		return err
	}
	return g.keepWindow(closing, SignedWindow{Records: records, Signature: identity.Sign(payload)})
}

// FillWindow keeps a list and its records that a peer served for the window
// that closing ends, once the signature of the checkpoint's signer verifies.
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

// Stored rows that passed are not verified again: see verifiedDomain when
// changing the rules.
func (g *Group) verifyWindowLocked(closing entmoot.RosterEntryID, window SignedWindow) error {
	base, next, ok := g.windowBoundsLocked(closing)
	if !ok {
		return fmt.Errorf("%w: this node does not hold the checkpoints of the window", entmoot.ErrRosterReject)
	}
	payload, err := windowSigningBytes(g.groupID, closing, window.Records)
	if err != nil {
		return err
	}
	if !keystore.Verify(next.Signer.EntmootPubKey, payload, window.Signature) {
		return fmt.Errorf("%w: the signer of the checkpoint did not sign this window", entmoot.ErrSigInvalid)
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

// RecordFollows reports whether a record sorts after a position in the order
// records are paged and windows are signed in: by timestamp, then id.
func RecordFollows(rec Record, timestampMS int64, id entmoot.RosterEntryID) bool {
	if rec.Timestamp != timestampMS {
		return rec.Timestamp > timestampMS
	}
	return bytes.Compare(rec.ID[:], id[:]) > 0
}

func sortRecords(records []Record) {
	sort.Slice(records, func(i, j int) bool {
		return RecordFollows(records[j], records[i].Timestamp, records[i].ID)
	})
}

type storedWindow struct {
	closing entmoot.RosterEntryID
	window  SignedWindow
	raw     []byte
}

func loadWindows(ctx context.Context, db *sql.DB, groupID entmoot.GroupID) ([]storedWindow, error) {
	rows, err := db.QueryContext(ctx,
		`SELECT checkpoint_id, window FROM membership_windows WHERE group_id = ?;`, groupID[:])
	if err != nil {
		return nil, fmt.Errorf("membership: read windows: %w", err)
	}
	defer rows.Close()
	var out []storedWindow
	for rows.Next() {
		var id []byte
		var stored storedWindow
		if err := rows.Scan(&id, &stored.raw); err != nil {
			return nil, fmt.Errorf("membership: scan window: %w", err)
		}
		if err := json.Unmarshal(stored.raw, &stored.window); err != nil || copy(stored.closing[:], id) != len(id) {
			return nil, fmt.Errorf("membership: stored window %x is malformed: %v", id, err)
		}
		out = append(out, stored)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("membership: iterate windows: %w", err)
	}
	return out, nil
}
