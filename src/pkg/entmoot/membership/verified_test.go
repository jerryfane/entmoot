package membership

import (
	"context"
	"strings"
	"testing"
)

// Rows that passed once are not verified again on the next open, but one that
// changed since is refused as before.
func TestOpenVerifiesAChangedRowAgain(t *testing.T) {
	f := newFixture(t, Policy{JoinRule: JoinRuleOpen, CheckpointEvery: DefaultCheckpointEvery})
	for range 2 {
		f.join(mustIdentity(t))
		f.tick(10)
		if _, _, err := f.group.SignCheckpoint(f.founder, true); err != nil {
			t.Fatal(err)
		}
	}
	member := mustIdentity(t)
	f.join(member)
	reopen := func() error {
		t.Helper()
		if err := f.group.Close(); err != nil {
			t.Fatal(err)
		}
		group, err := Open(f.root, f.groupID)
		if err != nil {
			return err
		}
		f.group = group
		return group.ClaimWriter()
	}
	remembered := func() (n int) {
		t.Helper()
		if err := f.group.db.QueryRow(`SELECT count(*) FROM membership_verified;`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	// Opening to read writes nothing; becoming the writer does.
	before := remembered()
	reader, err := Open(f.root, f.groupID)
	if err != nil {
		t.Fatal(err)
	}
	_ = reader.Close()
	if n := remembered(); n != before {
		t.Fatalf("a reader changed the store: %d rows remembered, before %d", n, before)
	}
	if err := reopen(); err != nil {
		t.Fatal(err)
	}
	// Three checkpoints, three joins and two windows.
	if n := remembered(); n != 8 {
		t.Fatalf("%d rows remembered, want 8", n)
	}
	stored, err := loadStore(context.Background(), f.group.db, f.groupID)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(stored.verified.added); n != 0 {
		t.Fatalf("%d checkpoints and records were verified again", n)
	}
	if err := reopen(); err != nil {
		t.Fatal(err)
	}
	if !f.group.IsMemberID(f.memberID(member)) || len(f.group.windows) != 2 {
		t.Fatalf("second open: %d windows, member %t", len(f.group.windows), f.group.IsMemberID(f.memberID(member)))
	}
	for table, id := range map[string]string{"membership_checkpoints": "checkpoint_id", "membership_records": "record_id"} {
		var key, raw []byte
		if err := f.group.db.QueryRow(`SELECT `+id+`, canonical_bytes FROM `+table+` ORDER BY timestamp_ms DESC LIMIT 1;`).Scan(&key, &raw); err != nil {
			t.Fatal(err)
		}
		// Still well-formed, but no longer what was signed.
		changed := strings.Replace(string(raw), `"timestamp":`, `"timestamp":1`, 1)
		if changed == string(raw) {
			t.Fatal("fixture: nothing changed")
		}
		set := `UPDATE ` + table + ` SET canonical_bytes = ? WHERE ` + id + ` = ?;`
		if _, err := f.group.db.Exec(set, []byte(changed), key); err != nil {
			t.Fatal(err)
		}
		if err := reopen(); err == nil {
			t.Fatalf("a changed row in %s was accepted", table)
		}
		db, err := openStoreDB(f.root + "/groups/" + f.groupID.DirName() + "/" + storeFileName)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(set, raw, key); err != nil {
			t.Fatal(err)
		}
		_ = db.Close()
		if err := reopen(); err != nil {
			t.Fatal(err)
		}
	}
	// A list belongs to one window only, and a digest no row has any more goes.
	if _, err := f.group.db.Exec(`UPDATE membership_windows SET window = (SELECT window FROM membership_windows ORDER BY checkpoint_id LIMIT 1);`); err != nil {
		t.Fatal(err)
	}
	if err := reopen(); err != nil {
		t.Fatal(err)
	}
	if n := remembered(); len(f.group.windows) != 1 || n != 7 {
		t.Fatalf("with one list in both windows: %d windows, %d rows remembered; want 1 and 7", len(f.group.windows), n)
	}
}

// The digests only save time: without them a group must still open.
func TestOpenWithoutVerifiedRows(t *testing.T) {
	f := newFixture(t, Policy{JoinRule: JoinRuleOpen, CheckpointEvery: DefaultCheckpointEvery})
	member := mustIdentity(t)
	f.join(member)
	for _, statement := range []string{`DROP TABLE IF EXISTS membership_verified;`, `CREATE TABLE membership_verified (other TEXT);`} {
		if _, err := f.group.db.Exec(statement); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.group.Close(); err != nil {
		t.Fatal(err)
	}
	group, err := Open(f.root, f.groupID)
	if err != nil {
		t.Fatal(err)
	}
	defer group.Close()
	if err := group.ClaimWriter(); err != nil {
		t.Fatalf("a node could not start without the digests: %v", err)
	}
	if !group.IsMemberID(f.memberID(member)) {
		t.Fatal("the member is missing")
	}
}
