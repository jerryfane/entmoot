package membership

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/canonical"
)

// storeAsDeltas rewrites the group's store the way a later version will: every
// checkpoint whose previous one is held becomes a delta.
func (f *fixture) storeAsDeltas(t *testing.T) {
	t.Helper()
	for id, cp := range f.group.checkpoints {
		previous, ok := f.group.checkpoints[cp.Previous]
		if !ok {
			continue
		}
		raw, err := canonical.Encode(diffCheckpoint(previous, cp))
		if err != nil {
			t.Fatal(err)
		}
		f.exec(t, `INSERT INTO membership_deltas (checkpoint_id, group_id, sequence, delta) VALUES (?, ?, ?, ?);`,
			id[:], f.groupID[:], int64(cp.Sequence), raw)
		f.exec(t, `DELETE FROM membership_checkpoints WHERE checkpoint_id = ?;`, id[:])
	}
	f.exec(t, `UPDATE membership_meta SET schema_version = ?;`, deltaSchemaVersion)
}

func (f *fixture) exec(t *testing.T, query string, args ...any) {
	t.Helper()
	if _, err := f.group.db.Exec(query, args...); err != nil {
		t.Fatal(err)
	}
}

func (f *fixture) count(t *testing.T, query string, args ...any) (n int) {
	t.Helper()
	if err := f.group.db.QueryRow(query, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func (f *fixture) reopen(t *testing.T) error {
	t.Helper()
	if err := f.group.Close(); err != nil {
		t.Fatal(err)
	}
	group, err := Open(f.root, f.groupID)
	if err != nil {
		return err
	}
	t.Cleanup(func() { _ = group.Close() })
	group.SetNow(func() time.Time { return time.UnixMilli(f.clockMS) })
	f.group = group
	return group.ClaimWriter()
}

func encodedCheckpoints(t *testing.T, g *Group) map[entmoot.RosterEntryID][]byte {
	t.Helper()
	out := make(map[entmoot.RosterEntryID][]byte)
	for id, cp := range g.checkpoints {
		raw, err := canonical.Encode(cp)
		if err != nil {
			t.Fatal(err)
		}
		out[id] = raw
	}
	return out
}

// A store that holds checkpoints as deltas is the same group, goes on as one,
// and is still checked: a delta that changed since is refused.
func TestOpenReadsCheckpointsStoredAsDeltas(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	left, banned := mustIdentity(t), mustIdentity(t)
	f.join(left)
	f.join(banned)
	f.signCheckpoint(t)
	f.apply(f.sign(left, Record{Kind: KindLeave}))
	f.apply(f.sign(f.founder, Record{Kind: KindRemove, Subject: f.info(banned), Banned: true}))
	f.join(mustIdentity(t))
	f.signCheckpoint(t)
	want := encodedCheckpoints(t, f.group)
	f.storeAsDeltas(t)
	if n := f.count(t, `SELECT count(*) FROM membership_deltas;`); n != 2 {
		t.Fatalf("fixture: %d deltas, want 2", n)
	}

	same := func() {
		t.Helper()
		got := encodedCheckpoints(t, f.group)
		if len(got) != len(want) {
			t.Fatalf("%d checkpoints, want %d", len(got), len(want))
		}
		for id, raw := range want {
			if !bytes.Equal(got[id], raw) {
				t.Fatalf("checkpoint %s changed", id)
			}
		}
	}
	for range 2 { // verified, then remembered as verified
		if err := f.reopen(t); err != nil {
			t.Fatal(err)
		}
		same()
	}
	stored, err := loadStore(context.Background(), f.group.db, f.groupID)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(stored.verified.added); n != 0 {
		t.Fatalf("%d rows were verified again", n)
	}

	// A new checkpoint is stored whole; the store stays one with deltas.
	f.join(mustIdentity(t))
	f.signCheckpoint(t)
	want = encodedCheckpoints(t, f.group)
	if err := f.reopen(t); err != nil {
		t.Fatal(err)
	}
	same()
	if v := f.count(t, `SELECT schema_version FROM membership_meta;`); v != deltaSchemaVersion {
		t.Fatalf("schema version %d, want %d", v, deltaSchemaVersion)
	}

	var key, raw []byte
	if err := f.group.db.QueryRow(`SELECT checkpoint_id, delta FROM membership_deltas ORDER BY sequence DESC LIMIT 1;`).Scan(&key, &raw); err != nil {
		t.Fatal(err)
	}
	changed := strings.Replace(string(raw), `"timestamp":`, `"timestamp":1`, 1)
	if changed == string(raw) {
		t.Fatal("fixture: nothing changed")
	}
	f.exec(t, `UPDATE membership_deltas SET delta = ? WHERE checkpoint_id = ?;`, []byte(changed), key)
	if err := f.reopen(t); err == nil {
		t.Fatal("a changed delta was accepted")
	}
}

// Dropping a checkpoint must not take away what the next one is rebuilt from.
// Only a chain without a founder-signed checkpoint loses old ones.
func TestDroppingACheckpointKeepsTheDeltaThatBuildsOnIt(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	admin := mustIdentity(t)
	f.join(admin)
	f.grantAdmin(f.memberID(admin))
	founders := f.signCheckpoint(t)
	sign := func() Checkpoint {
		t.Helper()
		f.join(mustIdentity(t))
		f.tick(10)
		cp, signed, err := f.group.SignCheckpoint(admin, true)
		if err != nil || !signed {
			t.Fatalf("admin checkpoint: signed=%t err=%v", signed, err)
		}
		return cp
	}
	var last Checkpoint
	for range 3 {
		last = sign()
	}
	f.exec(t, `DELETE FROM membership_checkpoints WHERE sequence <= ?;`, int64(founders.Sequence))
	if err := f.reopen(t); err != nil {
		t.Fatal(err)
	}
	f.storeAsDeltas(t)
	if err := f.reopen(t); err != nil {
		t.Fatal(err)
	}

	newest := sign()
	if n := len(f.group.checkpoints); n != 2 {
		t.Fatalf("fixture: %d checkpoints held, want 2", n)
	}
	if n := f.count(t, `SELECT count(*) FROM membership_deltas;`); n != 0 {
		t.Errorf("%d deltas left without the checkpoint they build on", n)
	}
	want := encodedCheckpoints(t, f.group)
	if err := f.reopen(t); err != nil {
		t.Fatal(err)
	}
	got := encodedCheckpoints(t, f.group)
	for _, id := range []entmoot.RosterEntryID{last.ID, newest.ID} {
		if len(want[id]) == 0 || !bytes.Equal(got[id], want[id]) {
			t.Errorf("checkpoint %s is not what it was", id)
		}
	}
	if f.group.Canonical().ID != newest.ID {
		t.Error("another checkpoint is canonical")
	}
}
