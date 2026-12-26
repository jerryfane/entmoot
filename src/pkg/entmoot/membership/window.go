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
)

// A window is the time between two neighbouring checkpoints on the canonical
// chain, named by the checkpoint that closes it. Where in it a member joined or
// left is in its records only, and a node that joined the group later is not
// served those: checkpoints replaced them. MemberAt then has to answer not a
// member for everybody who moved in that window, and the messages they sent
// before its end stay refused. WindowRecords serves the records of a window, and
// FillWindow stores what a peer served once it is proven.
//
// The proof is the checkpoint the window ends in: the records must reproduce
// it exactly (see windowReproduces), so a peer can withhold records but cannot
// invent or leave out a member's move.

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

// HoldsWindow reports whether this node can reproduce the window that closing
// ends. In a group of thousands that takes tens of milliseconds, so it is asked
// about one window at a time, and the answer is worth keeping: a window that is
// complete stays so.
func (g *Group) HoldsWindow(closing entmoot.RosterEntryID) bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	next, ok := g.checkpoints[closing]
	if !ok {
		return false
	}
	base, ok := g.checkpoints[next.Previous]
	if !ok {
		return false
	}
	_, complete := g.closedWindowLocked(base, next)
	return complete
}

// WindowRecords returns the records that changed the group in the window that
// closing ends, by timestamp and then id. It returns none when this node does
// not hold all of them, since a caller could not prove a part.
func (g *Group) WindowRecords(closing entmoot.RosterEntryID) []Record {
	g.mu.RLock()
	defer g.mu.RUnlock()
	next, ok := g.checkpoints[closing]
	if !ok {
		return nil
	}
	base, ok := g.checkpoints[next.Previous]
	if !ok {
		return nil
	}
	records, complete := g.closedWindowLocked(base, next)
	if !complete {
		return nil
	}
	out := make([]Record, 0, len(records))
	for _, rec := range records {
		out = append(out, cloneRecord(rec))
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Timestamp != out[j].Timestamp {
			return out[i].Timestamp < out[j].Timestamp
		}
		return bytes.Compare(out[i].ID[:], out[j].ID[:]) < 0
	})
	return out
}

// FillWindow keeps the records a peer served for the window that closing ends,
// after proving that they are that window: every one is signed and changes the
// group, and together they lead from the checkpoint before to closing.
//
// They are kept apart from the records this node holds itself. Those may
// include some the group's chain left out, such as a join accepted while this
// node was cut off, and with them the window would never reproduce.
func (g *Group) FillWindow(closing entmoot.RosterEntryID, records []Record) error {
	for _, rec := range records {
		if err := VerifyRecord(rec); err != nil {
			return err
		}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.verifyWindowLocked(closing, records); err != nil {
		return err
	}
	ctx := context.Background()
	tx, err := g.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("membership: begin window: %w", err)
	}
	kept := make([]Record, 0, len(records))
	for _, rec := range records {
		if err := insertWindowRecordTx(ctx, tx, closing, rec); err != nil {
			_ = tx.Rollback()
			return err
		}
		kept = append(kept, cloneRecord(rec))
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("membership: commit window: %w", err)
	}
	g.windows[closing] = kept
	return nil
}

func (g *Group) verifyWindowLocked(closing entmoot.RosterEntryID, records []Record) error {
	next, ok := g.checkpoints[closing]
	if !ok {
		return fmt.Errorf("%w: window ends in a checkpoint this node does not hold", entmoot.ErrRosterReject)
	}
	base, ok := g.checkpoints[next.Previous]
	if !ok {
		return fmt.Errorf("%w: window starts at a checkpoint this node does not hold", entmoot.ErrRosterReject)
	}
	for _, rec := range records {
		if rec.GroupID != g.groupID || rec.Timestamp > next.Timestamp || coveredBy(base, rec) {
			return fmt.Errorf("%w: record %s is outside the window", entmoot.ErrRosterReject, rec.ID.String())
		}
	}
	if effective, ok := windowReproduces(base, next, records); !ok || len(effective) != len(records) {
		return fmt.Errorf("%w: %d records do not lead to checkpoint %d, which covers %d",
			entmoot.ErrRosterReject, len(records), next.Sequence, next.Covered)
	}
	return nil
}

// closedWindowLocked returns the records that changed the group between base and
// next, and whether they are all there: a proven set, or else this node's own.
func (g *Group) closedWindowLocked(base, next Checkpoint) ([]Record, bool) {
	if proven, ok := g.windows[next.ID]; ok {
		return proven, true
	}
	return windowReproduces(base, next, g.windowLocked(base, next.Timestamp))
}

// windowReproduces returns the effective ones among records, and whether they
// reproduce next: the same membership from the same number of effective
// records. Only then do they say where inside the window a member joined or
// left; a set missing a leave would otherwise place the member in the group
// past it.
func windowReproduces(base, next Checkpoint, records []Record) ([]Record, bool) {
	state, effective := Project(base, records)
	return effective, uint64(len(effective)) == next.Covered && sameMembership(state, stateFrom(next))
}

func insertWindowRecordTx(ctx context.Context, tx *sql.Tx, closing entmoot.RosterEntryID, rec Record) error {
	encoded, err := canonical.Encode(rec)
	if err != nil {
		return fmt.Errorf("membership: encode window record: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT OR IGNORE INTO membership_windows (checkpoint_id, record_id, group_id, canonical_bytes)
		VALUES (?, ?, ?, ?);`, closing[:], rec.ID[:], rec.GroupID[:], encoded,
	); err != nil {
		return fmt.Errorf("membership: insert window record: %w", err)
	}
	return nil
}

func loadWindows(ctx context.Context, db *sql.DB, groupID entmoot.GroupID) (map[entmoot.RosterEntryID][]Record, error) {
	rows, err := db.QueryContext(ctx,
		`SELECT checkpoint_id, canonical_bytes FROM membership_windows WHERE group_id = ?;`, groupID[:])
	if err != nil {
		return nil, fmt.Errorf("membership: read windows: %w", err)
	}
	defer rows.Close()
	out := make(map[entmoot.RosterEntryID][]Record)
	for rows.Next() {
		var id, raw []byte
		if err := rows.Scan(&id, &raw); err != nil {
			return nil, fmt.Errorf("membership: scan window: %w", err)
		}
		var closing entmoot.RosterEntryID
		if len(id) != len(closing) {
			return nil, fmt.Errorf("membership: stored window checkpoint id is malformed")
		}
		copy(closing[:], id)
		var rec Record
		if err := json.Unmarshal(raw, &rec); err != nil {
			return nil, fmt.Errorf("membership: decode window record: %w", err)
		}
		if err := verifyStoredBytes(rec, raw); err != nil {
			return nil, fmt.Errorf("membership: window record %s: %w", rec.ID, err)
		}
		out[closing] = append(out[closing], rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("membership: iterate windows: %w", err)
	}
	return out, nil
}
