package store

import (
	"context"
	"database/sql"
	"path/filepath"
	"slices"
	"testing"

	"entmoot/pkg/entmoot"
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
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err := sql.Open("sqlite", filepath.Join(root, "groups", gid.DirName(), "messages.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	if _, err := raw.Exec(`
		DROP TRIGGER messages_arrival_insert;
		DROP TRIGGER messages_arrival_delete;
		DROP TABLE message_arrivals;`); err != nil {
		t.Fatalf("make it an older store: %v", err)
	}

	s, err = OpenSQLite(root)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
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

func TestArrivalPosition(t *testing.T) {
	s, gid, author := mustOpenSQLite(t), randGroupID(t), testAuthor(1, 0xAA)
	second := mkMsg(t, gid, author, 20, "b")
	putAll(t, s, gid, mkMsg(t, gid, author, 10, "a"), second, mkMsg(t, gid, author, 30, "c"))
	gone := entmoot.MessageID{0x99}
	for _, tc := range []struct {
		name      string
		id        entmoot.MessageID
		seq, date int64
		want      int64
	}{
		{"held message", second.ID, 0, 20, 2},
		{"held message, wrong number", second.ID, 3, 20, 2},
		{"pruned message, its number", gone, 1, 30, 1},
		{"pruned message, no number: its date again", gone, 0, 20, 1},
		{"pruned message, no number, newest date", gone, 0, 40, 3},
		{"number of a replaced store: by date", gone, 500, 20, 1},
	} {
		got, err := s.ArrivalPosition(context.Background(), gid, tc.id, tc.seq, tc.date)
		if err != nil || got != tc.want {
			t.Errorf("%s: position = %d, %v, want %d", tc.name, got, err, tc.want)
		}
	}
}
