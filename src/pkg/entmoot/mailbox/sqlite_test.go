package mailbox

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"

	"entmoot/pkg/entmoot/store"
)

// A cursor stored before cursors had a number keeps its place.
func TestCursorOfAnOlderVersionKeepsItsPlace(t *testing.T) {
	ctx := context.Background()
	gid, dir := groupID(1), t.TempDir()
	st, err := store.OpenSQLite(dir)
	if err != nil {
		t.Fatal(err)
	}
	for i := int64(1); i <= 3; i++ {
		if _, err := st.Put(ctx, gid, message(gid, i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	messages, err := sql.Open("sqlite", filepath.Join(dir, "groups", gid.DirName(), "messages.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := messages.Exec(`
DROP TRIGGER messages_arrival_insert;
DROP TRIGGER messages_arrival_delete;
DROP TABLE message_arrivals;
DROP TABLE arrival_store;`); err != nil {
		t.Fatalf("make it a store of an older version: %v", err)
	}
	if err := messages.Close(); err != nil {
		t.Fatal(err)
	}
	if st, err = store.OpenSQLite(dir); err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	read := message(gid, 2)
	db, err := sql.Open("sqlite", filepath.Join(dir, "mailbox.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`
CREATE TABLE mailbox_cursors (
  group_id      BLOB NOT NULL,
  client_id     TEXT NOT NULL,
  message_id    BLOB NOT NULL,
  timestamp_ms  INTEGER NOT NULL,
  updated_at_ms INTEGER NOT NULL,
  PRIMARY KEY (group_id, client_id)
);`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO mailbox_cursors VALUES (?, 'ios-1', ?, 2, 1)`, gid[:], read.ID[:]); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	cursors, err := OpenSQLiteCursorStore(dir)
	if err != nil {
		t.Fatalf("open an older cursor store: %v", err)
	}
	defer cursors.Close()
	if got, err := cursors.GetCursor(ctx, gid, "ios-1"); err != nil || got != (Cursor{MessageID: read.ID, TimestampMS: 2}) {
		t.Fatalf("older cursor = %+v, %v, want it without a number", got, err)
	}
	svc, err := NewWithCursorStore(st, cursors, nil)
	if err != nil {
		t.Fatal(err)
	}
	page, err := svc.Pull(ctx, gid, "ios-1", 0)
	if err != nil {
		t.Fatal(err)
	}
	if page.Count != 1 || page.Messages[0].TimestampMS != 3 {
		t.Fatalf("pull = %+v, want only the third message", page.Messages)
	}
}

func TestSQLiteCursorStorePersistsAcrossReopen(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	gid := groupID(1)
	first := Cursor{MessageID: messageID(1), TimestampMS: 1, Number: store.ArrivalNumber{Store: "s", Seq: 3}}
	second := Cursor{MessageID: messageID(2), TimestampMS: 2, Number: store.ArrivalNumber{Store: "s", Seq: 7}}

	cursors, err := OpenSQLiteCursorStore(dir)
	if err != nil {
		t.Fatalf("OpenSQLiteCursorStore: %v", err)
	}
	if replaced, err := cursors.ReplaceCursor(ctx, gid, "ios-1", Cursor{}, first); err != nil || !replaced {
		t.Fatalf("store the first cursor = %t, %v, want true", replaced, err)
	}
	if err := cursors.Close(); err != nil {
		t.Fatalf("Close first: %v", err)
	}

	cursors, err = OpenSQLiteCursorStore(dir)
	if err != nil {
		t.Fatalf("OpenSQLiteCursorStore reopen: %v", err)
	}
	defer func() { _ = cursors.Close() }()
	got, err := cursors.GetCursor(ctx, gid, "ios-1")
	if err != nil {
		t.Fatalf("GetCursor: %v", err)
	}
	if got != first {
		t.Fatalf("cursor after reopen = %+v, want %+v", got, first)
	}
	otherNumber := first
	otherNumber.Number.Seq++
	otherStore := first
	otherStore.Number.Store = "other"
	for _, stale := range []Cursor{{}, second, otherNumber, otherStore} {
		if replaced, err := cursors.ReplaceCursor(ctx, gid, "ios-1", stale, second); err != nil || replaced {
			t.Fatalf("replace %+v, which is not stored = %t, %v, want false", stale, replaced, err)
		}
	}
	if replaced, err := cursors.ReplaceCursor(ctx, gid, "ios-1", first, second); err != nil || !replaced {
		t.Fatalf("replace the stored cursor = %t, %v, want true", replaced, err)
	}
	if got, err = cursors.GetCursor(ctx, gid, "ios-1"); err != nil || got != second {
		t.Fatalf("cursor = %+v, %v, want %+v", got, err, second)
	}
}

// An older version on the same database moves the cursor and leaves the number
// of the message before.
func TestCursorMovedByAnOlderVersionHasNoNumber(t *testing.T) {
	ctx := context.Background()
	dir, gid := t.TempDir(), groupID(1)
	cursors, err := OpenSQLiteCursorStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer cursors.Close()
	numbered := Cursor{MessageID: messageID(1), TimestampMS: 1, Number: store.ArrivalNumber{Store: "s", Seq: 1}}
	if _, err := cursors.ReplaceCursor(ctx, gid, "ios-1", Cursor{}, numbered); err != nil {
		t.Fatal(err)
	}
	moved := Cursor{MessageID: messageID(2), TimestampMS: 2}
	if _, err := cursors.db.Exec(`
INSERT INTO mailbox_cursors (group_id, client_id, message_id, timestamp_ms, updated_at_ms)
VALUES (?, 'ios-1', ?, 2, 2)
ON CONFLICT(group_id, client_id) DO UPDATE SET
  message_id = excluded.message_id, timestamp_ms = excluded.timestamp_ms, updated_at_ms = excluded.updated_at_ms`,
		gid[:], moved.MessageID[:]); err != nil {
		t.Fatal(err)
	}
	if got, err := cursors.GetCursor(ctx, gid, "ios-1"); err != nil || got != moved {
		t.Fatalf("cursor = %+v, %v, want %+v", got, err, moved)
	}
	next := Cursor{MessageID: messageID(3), TimestampMS: 3, Number: store.ArrivalNumber{Store: "s", Seq: 3}}
	if replaced, err := cursors.ReplaceCursor(ctx, gid, "ios-1", moved, next); err != nil || !replaced {
		t.Fatalf("replace the moved cursor = %t, %v, want true", replaced, err)
	}
	if got, err := cursors.GetCursor(ctx, gid, "ios-1"); err != nil || got != next {
		t.Fatalf("cursor = %+v, %v, want %+v", got, err, next)
	}
}
