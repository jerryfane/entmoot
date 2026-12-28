package mailbox

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"

	"entmoot/pkg/entmoot/store/storetest"
)

// A cursor stored before cursors had a number keeps its place.
func TestCursorOfAnOlderVersionKeepsItsPlace(t *testing.T) {
	ctx := context.Background()
	gid, dir := groupID(1), t.TempDir()
	st := storetest.New(t)
	for i := int64(1); i <= 3; i++ {
		if _, err := st.Put(ctx, gid, message(gid, i)); err != nil {
			t.Fatal(err)
		}
	}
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
	newer := Cursor{MessageID: messageID(2), TimestampMS: 2, Sequence: 7}
	older := Cursor{MessageID: messageID(1), TimestampMS: 1, Sequence: 3}
	accept := func(Cursor) (bool, error) { return true, nil }
	refuse := func(Cursor) (bool, error) { return false, nil }

	cursors, err := OpenSQLiteCursorStore(dir)
	if err != nil {
		t.Fatalf("OpenSQLiteCursorStore: %v", err)
	}
	advanced, err := cursors.AckCursor(ctx, gid, "ios-1", newer, accept)
	if err != nil {
		t.Fatalf("AckCursor newer: %v", err)
	}
	if !advanced {
		t.Fatalf("AckCursor newer did not advance")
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
	if got != newer {
		t.Fatalf("cursor after reopen = %+v, want %+v", got, newer)
	}
	advanced, err = cursors.AckCursor(ctx, gid, "ios-1", older, refuse)
	if err != nil {
		t.Fatalf("AckCursor older: %v", err)
	}
	if advanced {
		t.Fatalf("AckCursor older advanced")
	}
	got, err = cursors.GetCursor(ctx, gid, "ios-1")
	if err != nil {
		t.Fatalf("GetCursor after older ack: %v", err)
	}
	if got != newer {
		t.Fatalf("cursor after older ack = %+v, want %+v", got, newer)
	}
}
