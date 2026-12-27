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

// storeWhole rewrites the group's store the way versions up to v1.5.127 did:
// every checkpoint whole, and none remembered as verified.
func (f *fixture) storeWhole(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	tx, err := f.group.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	for _, cp := range f.group.checkpoints {
		if err := storeWholeTx(ctx, tx, cp); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	f.exec(t, `UPDATE membership_meta SET schema_version = ?;`, schemaVersion)
	f.exec(t, `DELETE FROM membership_verified;`)
}

// stored counts the checkpoints stored whole and those stored as deltas.
func (f *fixture) stored(t *testing.T) (whole, deltas, version int) {
	t.Helper()
	return f.count(t, `SELECT count(*) FROM membership_checkpoints;`),
		f.count(t, `SELECT count(*) FROM membership_deltas;`),
		f.count(t, `SELECT schema_version FROM membership_meta;`)
}

func (f *fixture) requireStored(t *testing.T, whole, deltas, version int) {
	t.Helper()
	if w, d, v := f.stored(t); w != whole || d != deltas || v != version {
		t.Fatalf("%d checkpoints whole, %d as deltas, schema version %d; want %d, %d and %d", w, d, v, whole, deltas, version)
	}
}

// threeCheckpoints makes a group whose lists gain, change and lose entries.
func threeCheckpoints(t *testing.T) *fixture {
	t.Helper()
	f := newFixture(t, DefaultPolicy())
	left, banned := mustIdentity(t), mustIdentity(t)
	f.join(left)
	f.join(banned)
	for range 40 { // so that a whole checkpoint takes several pages
		f.join(mustIdentity(t))
	}
	f.signCheckpoint(t)
	f.apply(f.sign(left, Record{Kind: KindLeave}))
	f.apply(f.sign(f.founder, Record{Kind: KindRemove, Subject: f.info(banned), Banned: true}))
	f.join(mustIdentity(t))
	f.signCheckpoint(t)
	return f
}

func requireSameCheckpoints(t *testing.T, g *Group, want map[entmoot.RosterEntryID][]byte) {
	t.Helper()
	got := encodedCheckpoints(t, g)
	if len(got) != len(want) {
		t.Fatalf("%d checkpoints, want %d", len(got), len(want))
	}
	for id, raw := range want {
		if !bytes.Equal(got[id], raw) {
			t.Fatalf("checkpoint %s changed", id)
		}
	}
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
	f := threeCheckpoints(t)
	want := encodedCheckpoints(t, f.group)
	f.requireStored(t, 1, 2, deltaSchemaVersion)
	for range 2 { // verified, then remembered as verified
		if err := f.reopen(t); err != nil {
			t.Fatal(err)
		}
		requireSameCheckpoints(t, f.group, want)
	}
	stored, err := loadStore(context.Background(), f.group.db, f.groupID)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(stored.verified.added); n != 0 {
		t.Fatalf("%d rows were verified again", n)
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

// The writer converts a store of an earlier version: the same checkpoints, not
// verified again, in a smaller file.
func TestClaimWriterConvertsAStoreOfWholeCheckpoints(t *testing.T) {
	f := threeCheckpoints(t)
	want := encodedCheckpoints(t, f.group)
	f.storeWhole(t)
	f.requireStored(t, 3, 0, schemaVersion)
	before := f.count(t, `PRAGMA page_count;`)

	reader, err := Open(f.root, f.groupID)
	if err != nil {
		t.Fatal(err)
	}
	_ = reader.Close()
	f.requireStored(t, 3, 0, schemaVersion)

	for range 2 {
		if err := f.reopen(t); err != nil {
			t.Fatal(err)
		}
		requireSameCheckpoints(t, f.group, want)
		f.requireStored(t, 1, 2, deltaSchemaVersion)
	}
	if after := f.count(t, `PRAGMA page_count;`); after >= before {
		t.Errorf("the file has %d pages, before %d", after, before)
	}
	f.storeWhole(t)
	if err := f.reopen(t); err != nil {
		t.Fatal(err)
	}
	stored, err := loadStore(context.Background(), f.group.db, f.groupID)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(stored.verified.added); n != 0 {
		t.Errorf("%d rows are verified again after the conversion", n)
	}
}

// While another process reads, the conversion still happens, and that the files
// could not shrink yet is reported.
func TestShrinkingBesideAReaderIsReported(t *testing.T) {
	f := threeCheckpoints(t)
	want := encodedCheckpoints(t, f.group)
	f.storeWhole(t)
	reader, err := Open(f.root, f.groupID)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	tx, err := reader.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	var n int
	if err := tx.QueryRow(`SELECT count(*) FROM membership_checkpoints;`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := storeAsDeltas(ctx, f.group.db, f.group.checkpoints, &verifiedRows{}); err != nil {
		t.Fatal(err)
	}
	f.requireStored(t, 1, 2, deltaSchemaVersion)
	if err := shrinkStore(ctx, f.group.db); err == nil {
		t.Fatal("a reader kept the files from shrinking, and nothing was reported")
	}
	if err := f.reopen(t); err != nil {
		t.Fatal(err)
	}
	requireSameCheckpoints(t, f.group, want)
}

// A conversion that fails half-way leaves the store as it was, does not keep
// the node from starting, and is made up for later.
func TestFailedConversionLeavesTheStoreAsItWas(t *testing.T) {
	f := threeCheckpoints(t)
	want := encodedCheckpoints(t, f.group)
	f.storeWhole(t)
	f.exec(t, `CREATE TRIGGER fail BEFORE DELETE ON membership_checkpoints WHEN OLD.sequence = 2 BEGIN SELECT RAISE(ABORT, 'disk full'); END;`)
	if err := f.reopen(t); err != nil {
		t.Fatalf("the node could not start: %v", err)
	}
	requireSameCheckpoints(t, f.group, want)
	f.requireStored(t, 3, 0, schemaVersion)

	f.exec(t, `DROP TRIGGER fail;`)
	if err := f.reopen(t); err != nil {
		t.Fatal(err)
	}
	requireSameCheckpoints(t, f.group, want)
	f.requireStored(t, 1, 2, deltaSchemaVersion)
}

// Between Open and ClaimWriter another writer may have dropped a checkpoint
// this process still remembers. A delta to it could never be read again.
func TestNoDeltaToACheckpointTheStoreLost(t *testing.T) {
	f := threeCheckpoints(t)
	f.storeWhole(t)
	if err := f.group.Close(); err != nil {
		t.Fatal(err)
	}
	group, err := Open(f.root, f.groupID)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = group.Close() })
	f.group = group
	f.exec(t, `DELETE FROM membership_checkpoints WHERE sequence = 0;`)
	if err := group.ClaimWriter(); err != nil {
		t.Fatal(err)
	}
	f.requireStored(t, 1, 1, deltaSchemaVersion)
	if err := f.reopen(t); err != nil {
		t.Fatalf("the store cannot be opened any more: %v", err)
	}
	if n := len(f.group.checkpoints); n != 2 {
		t.Fatalf("%d checkpoints, want 2", n)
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
	f.storeWhole(t)
	f.exec(t, `DELETE FROM membership_checkpoints WHERE sequence <= ?;`, int64(founders.Sequence))
	if err := f.reopen(t); err != nil {
		t.Fatal(err)
	}
	if n := f.count(t, `SELECT count(*) FROM membership_deltas;`); n != 2 {
		t.Fatalf("fixture: %d deltas, want 2", n)
	}

	newest := sign()
	if n := len(f.group.checkpoints); n != 2 {
		t.Fatalf("fixture: %d checkpoints held, want 2", n)
	}
	// The older one lost what it built on; the newest builds on the older.
	f.requireStored(t, 1, 1, deltaSchemaVersion)
	if n := f.count(t, `SELECT count(*) FROM membership_checkpoints WHERE checkpoint_id = ?;`, last.ID[:]); n != 1 {
		t.Error("the checkpoint whose previous one is gone is not stored whole")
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
