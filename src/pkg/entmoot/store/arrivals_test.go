package store

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"slices"
	"testing"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/canonical"
)

func arrivals(t *testing.T, s *SQLite, gid entmoot.GroupID) (contents []string, seqs []int64) {
	t.Helper()
	got, err := s.ArrivalsAfter(context.Background(), gid, 0, 0)
	if err != nil {
		t.Fatalf("ArrivalsAfter: %v", err)
	}
	for _, arrival := range got {
		contents = append(contents, string(arrival.Message.Content))
		seqs = append(seqs, arrival.Seq)
	}
	return contents, seqs
}

func putAll(t *testing.T, s *SQLite, gid entmoot.GroupID, msgs ...entmoot.Message) {
	t.Helper()
	for _, msg := range msgs {
		if _, err := s.Put(context.Background(), gid, msg); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}
}

// A store from before the numbers gets them by date when it is opened, and from
// then on a binary that knows nothing of them numbers what it stores.
func TestOpenNumbersMessagesOfAnOlderStore(t *testing.T) {
	root, gid, author := t.TempDir(), randGroupID(t), testAuthor(1, 0xAA)
	s, err := OpenSQLite(root)
	if err != nil {
		t.Fatal(err)
	}
	putAll(t, s, gid, mkMsg(t, gid, author, 30, "third"), mkMsg(t, gid, author, 10, "first"), mkMsg(t, gid, author, 20, "second"))
	s, raw := upgradeOlderStore(t, s, root, gid)
	if got, _ := arrivals(t, s, gid); !slices.Equal(got, []string{"first", "second", "third"}) {
		t.Fatalf("arrivals after the upgrade = %q, want them by date", got)
	}

	if _, err := raw.Exec(`
		INSERT INTO messages (message_id, group_id, author_member_id, timestamp_ms, content, parents, signature, canonical_bytes)
		SELECT randomblob(32), group_id, author_member_id, 5, content, parents, signature, canonical_bytes
		FROM messages WHERE timestamp_ms = 10;`); err != nil {
		t.Fatalf("insert as an older binary does: %v", err)
	}
	if got, _ := arrivals(t, s, gid); !slices.Equal(got, []string{"first", "second", "third", "first"}) {
		t.Fatalf("arrivals after an older binary stored one = %q, want it last", got)
	}
}

// A number given again would hide the new message from a reader that is past it.
func TestArrivalNumbersAreNotReusedAfterAPrune(t *testing.T) {
	ctx := context.Background()
	s, gid, author := mustOpenSQLite(t), randGroupID(t), testAuthor(1, 0xAA)
	putAll(t, s, gid, mkMsg(t, gid, author, 10, "a"), mkMsg(t, gid, author, 20, "b"))
	if n, err := s.PruneBefore(ctx, gid, 100); err != nil || n != 2 {
		t.Fatalf("PruneBefore = %d, %v, want 2", n, err)
	}
	if n, err := s.CountArrivalsAfter(ctx, gid, 0); err != nil || n != 0 {
		t.Fatalf("arrivals after the prune = %d, %v, want 0", n, err)
	}
	putAll(t, s, gid, mkMsg(t, gid, author, 200, "c"))
	if _, seqs := arrivals(t, s, gid); !slices.Equal(seqs, []int64{3}) {
		t.Fatalf("numbers after the prune = %v, want [3]", seqs)
	}
}

// upgradeOlderStore closes s, takes its arrival numbers away and opens it as
// this version finds a store of an older one. raw bypasses this version.
func upgradeOlderStore(t *testing.T, s *SQLite, root string, gid entmoot.GroupID) (upgraded *SQLite, raw *sql.DB) {
	t.Helper()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err := sql.Open("sqlite", filepath.Join(root, "groups", gid.DirName(), "messages.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = raw.Close() })
	if _, err := raw.Exec(`
		DROP TRIGGER messages_arrival_insert;
		DROP TRIGGER messages_arrival_delete;
		DROP TABLE message_arrivals;
		DROP TABLE arrival_store;`); err != nil {
		t.Fatalf("make it an older store: %v", err)
	}
	upgraded, err = OpenSQLite(root)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = upgraded.Close() })
	return upgraded, raw
}

// wantPosition also checks what a reader at the position gets.
func wantPosition(t *testing.T, s *SQLite, gid entmoot.GroupID, number ArrivalNumber, id entmoot.MessageID, date, want int64) {
	t.Helper()
	got, err := s.ArrivalPosition(context.Background(), gid, number, id, date)
	if err != nil || got != want {
		t.Errorf("position = %d, %v, want %d", got, err, want)
	}
}

func TestArrivalPosition(t *testing.T) {
	root, gid, author := t.TempDir(), randGroupID(t), testAuthor(1, 0xAA)
	s, err := OpenSQLite(root)
	if err != nil {
		t.Fatal(err)
	}
	second := mkMsg(t, gid, author, 20, "b")
	putAll(t, s, gid, mkMsg(t, gid, author, 10, "a"), second, mkMsg(t, gid, author, 30, "c"))
	s, _ = upgradeOlderStore(t, s, root, gid)
	held, err := s.GetArrival(context.Background(), gid, second.ID)
	if err != nil || held.Seq != 2 || held.Store == "" || held.Message.ID != second.ID {
		t.Fatalf("GetArrival = %+v, %v, want number 2", held, err)
	}
	if _, err := s.GetArrival(context.Background(), gid, entmoot.MessageID{0x99}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetArrival of an unknown message: %v, want ErrNotFound", err)
	}
	if n, err := s.PruneBefore(context.Background(), gid, 15); err != nil || n != 1 {
		t.Fatalf("PruneBefore = %d, %v, want 1", n, err)
	}
	number := func(seq int64) ArrivalNumber { return ArrivalNumber{Store: held.Store, Seq: seq} }
	none, gone := ArrivalNumber{}, entmoot.MessageID{0x99}
	for _, tc := range []struct {
		name   string
		number ArrivalNumber
		id     entmoot.MessageID
		date   int64
		want   int64
	}{
		{"its number", number(2), second.ID, 20, 2},
		{"its number, held under a later one", number(1), second.ID, 20, 1},
		{"its number, message pruned", number(1), gone, 30, 1},
		{"a number another message has", number(3), second.ID, 20, 2},
		{"no number, message held", none, second.ID, 20, 2},
		{"no number, message pruned: its date again", none, gone, 20, 1},
		{"no number, message pruned, newest date", none, gone, 40, 3},
		{"number of another store", ArrivalNumber{Store: "other", Seq: 3}, gone, 20, 1},
		{"number never given", number(500), gone, 20, 1},
	} {
		t.Run(tc.name, func(t *testing.T) { wantPosition(t, s, gid, tc.number, tc.id, tc.date, tc.want) })
	}
}

// Nobody knows what an older cursor has seen of the messages stored after the
// upgrade, so they all come, also with nothing left from before.
func TestArrivalPositionOfAnOlderCursorIncludesLateMessages(t *testing.T) {
	ctx := context.Background()
	root, gid, author := t.TempDir(), randGroupID(t), testAuthor(1, 0xAA)
	s, err := OpenSQLite(root)
	if err != nil {
		t.Fatal(err)
	}
	read, kept := mkMsg(t, gid, author, 10, "read"), mkMsg(t, gid, author, 20, "kept")
	putAll(t, s, gid, read, kept)
	s, _ = upgradeOlderStore(t, s, root, gid)
	wantPosition(t, s, gid, ArrivalNumber{}, entmoot.MessageID{0x99}, 100, 2)
	putAll(t, s, gid, mkMsg(t, gid, author, 5, "late"))
	wantPosition(t, s, gid, ArrivalNumber{}, entmoot.MessageID{0x99}, 100, 2)
	if n, err := s.PruneBefore(ctx, gid, 100); err != nil || n != 3 {
		t.Fatalf("PruneBefore = %d, %v, want 3", n, err)
	}
	wantPosition(t, s, gid, ArrivalNumber{}, entmoot.MessageID{0x99}, 100, 2)
}

// The same when the cursor's own message is held and came after the upgrade, as
// an older version that still shares the cursors leaves it.
func TestArrivalPositionOfAHeldOlderCursorIncludesLateMessages(t *testing.T) {
	root, gid, author := t.TempDir(), randGroupID(t), testAuthor(1, 0xAA)
	s, err := OpenSQLite(root)
	if err != nil {
		t.Fatal(err)
	}
	putAll(t, s, gid, mkMsg(t, gid, author, 100, "read"))
	s, _ = upgradeOlderStore(t, s, root, gid)
	live := mkMsg(t, gid, author, 200, "live")
	putAll(t, s, gid, mkMsg(t, gid, author, 50, "late"), live)
	wantPosition(t, s, gid, ArrivalNumber{}, live.ID, 200, 1)
	// Another store gave the same message the same number, after other messages.
	wantPosition(t, s, gid, ArrivalNumber{Store: "other", Seq: 3}, live.ID, 200, 1)
}

// An older version delivered a reply after its parent, whatever the dates.
func TestArrivalPositionOfAnOlderCursorFollowsItsOrder(t *testing.T) {
	root, gid, author := t.TempDir(), randGroupID(t), testAuthor(1, 0xAA)
	s, err := OpenSQLite(root)
	if err != nil {
		t.Fatal(err)
	}
	before, parent := mkMsg(t, gid, author, 10, "before"), mkMsg(t, gid, author, 100, "parent")
	reply := mkMsg(t, gid, author, 50, "reply")
	reply.Parents = []entmoot.MessageID{parent.ID}
	reply.ID = canonical.MessageID(reply)
	putAll(t, s, gid, before, parent, reply)
	s, _ = upgradeOlderStore(t, s, root, gid)
	if got, _ := arrivals(t, s, gid); !slices.Equal(got, []string{"before", "reply", "parent"}) {
		t.Fatalf("arrivals = %q, so this does not test the case", got)
	}
	wantPosition(t, s, gid, ArrivalNumber{}, before.ID, 10, 1)
	wantPosition(t, s, gid, ArrivalNumber{}, parent.ID, 100, 1)
	wantPosition(t, s, gid, ArrivalNumber{}, reply.ID, 50, 2)
}

// Two processes can both see a store without numbers. The second must not give
// other numbers or another name.
func TestSecondUpgradeOfAStoreChangesNothing(t *testing.T) {
	root, gid, author := t.TempDir(), randGroupID(t), testAuthor(1, 0xAA)
	s, err := OpenSQLite(root)
	if err != nil {
		t.Fatal(err)
	}
	first := mkMsg(t, gid, author, 10, "a")
	putAll(t, s, gid, first)
	s, raw := upgradeOlderStore(t, s, root, gid)
	putAll(t, s, gid, mkMsg(t, gid, author, 20, "b"))
	before, err := s.GetArrival(context.Background(), gid, first.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Exec(arrivalSchema); err != nil {
		t.Fatalf("second upgrade: %v", err)
	}
	after, err := s.GetArrival(context.Background(), gid, first.ID)
	if err != nil || after.ArrivalNumber != before.ArrivalNumber {
		t.Fatalf("number after the second upgrade = %+v, %v, want %+v", after.ArrivalNumber, err, before.ArrivalNumber)
	}
	var upgradedThrough int64
	if err := raw.QueryRow(`SELECT upgraded_through FROM arrival_store;`).Scan(&upgradedThrough); err != nil || upgradedThrough != 1 {
		t.Fatalf("upgraded_through = %d, %v, want 1", upgradedThrough, err)
	}
}
