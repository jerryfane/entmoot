package membership

import (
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
		if err == nil {
			f.group = group
		}
		return err
	}
	remembered := func() (n int) {
		t.Helper()
		if err := f.group.db.QueryRow(`SELECT count(*) FROM membership_verified;`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if err := reopen(); err != nil {
		t.Fatal(err)
	}
	// Three checkpoints, three joins and two windows.
	if n := remembered(); n != 8 {
		t.Fatalf("%d rows remembered, want 8", n)
	}
	if err := reopen(); err != nil {
		t.Fatal(err)
	}
	if n := remembered(); n != 8 || !f.group.IsMemberID(f.memberID(member)) || len(f.group.windows) != 2 {
		t.Fatalf("second open: %d rows remembered, %d windows, member %t", n, len(f.group.windows), f.group.IsMemberID(f.memberID(member)))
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
}
