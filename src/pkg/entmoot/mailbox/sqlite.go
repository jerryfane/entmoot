package mailbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"time"

	"entmoot/internal/sqlitewal"
	"entmoot/pkg/entmoot"
)

// An older version that shares the database changes message_id and leaves the
// arrival columns as they are, so they count only for arrival_message_id.
const sqliteCursorSchema = `
CREATE TABLE IF NOT EXISTS mailbox_cursors (
  group_id      BLOB NOT NULL,
  client_id     TEXT NOT NULL,
  message_id    BLOB NOT NULL,
  timestamp_ms  INTEGER NOT NULL,
  updated_at_ms INTEGER NOT NULL,
  arrival_seq   INTEGER NOT NULL DEFAULT 0,
  arrival_store TEXT NOT NULL DEFAULT '',
  arrival_message_id BLOB,
  PRIMARY KEY (group_id, client_id)
);

CREATE INDEX IF NOT EXISTS idx_mailbox_cursors_client
  ON mailbox_cursors(client_id);
`

// SQLiteCursorStore persists ESP mailbox cursors in <dataDir>/mailbox.sqlite.
type SQLiteCursorStore struct {
	db   *sql.DB
	once sync.Once
}

// OpenSQLiteCursorStore opens or creates the durable mailbox cursor database.
func OpenSQLiteCursorStore(dataDir string) (*SQLiteCursorStore, error) {
	if dataDir == "" {
		return nil, errors.New("mailbox: SQLite data dir is empty")
	}
	absDir, err := filepath.Abs(dataDir)
	if err != nil {
		return nil, fmt.Errorf("mailbox: resolve data dir %q: %w", dataDir, err)
	}
	if err := os.MkdirAll(absDir, 0o700); err != nil {
		return nil, fmt.Errorf("mailbox: mkdir data dir %q: %w", absDir, err)
	}

	dbPath := filepath.Join(absDir, "mailbox.sqlite")
	if _, err := os.Stat(dbPath); errors.Is(err, os.ErrNotExist) {
		f, err := os.OpenFile(dbPath, os.O_CREATE|os.O_WRONLY, 0o600)
		if err != nil {
			return nil, fmt.Errorf("mailbox: precreate %q: %w", dbPath, err)
		}
		if err := f.Close(); err != nil {
			return nil, fmt.Errorf("mailbox: close precreate %q: %w", dbPath, err)
		}
	} else if err != nil {
		return nil, fmt.Errorf("mailbox: stat %q: %w", dbPath, err)
	}

	q := url.Values{}
	q.Add("_pragma", "synchronous(NORMAL)")
	q.Add("_pragma", "busy_timeout(5000)")

	db, err := sqlitewal.Open(dbPath, q)
	if err != nil {
		return nil, fmt.Errorf("mailbox: open sqlite %q: %w", dbPath, err)
	}
	if _, err := db.Exec(sqliteCursorSchema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("mailbox: apply schema: %w", err)
	}
	for _, column := range []struct{ name, definition string }{
		{"arrival_seq", "INTEGER NOT NULL DEFAULT 0"},
		{"arrival_store", "TEXT NOT NULL DEFAULT ''"},
		{"arrival_message_id", "BLOB"},
	} {
		if err := addCursorColumn(db, column.name, column.definition); err != nil {
			_ = db.Close()
			return nil, err
		}
	}
	return &SQLiteCursorStore{db: db}, nil
}

// addCursorColumn upgrades a database from before cursors had the column.
func addCursorColumn(db *sql.DB, name, definition string) error {
	const count = `SELECT count(*) FROM pragma_table_info('mailbox_cursors') WHERE name = ?`
	var present int
	if err := db.QueryRow(count, name).Scan(&present); err != nil {
		return fmt.Errorf("mailbox: inspect cursors: %w", err)
	}
	if present > 0 {
		return nil
	}
	if _, err := db.Exec(`ALTER TABLE mailbox_cursors ADD COLUMN ` + name + ` ` + definition); err != nil {
		// Another process may have added it since the look above.
		if again := db.QueryRow(count, name).Scan(&present); again == nil && present > 0 {
			return nil
		}
		return fmt.Errorf("mailbox: add %s to cursors: %w", name, err)
	}
	return nil
}

// GetCursor implements CursorStore.
func (s *SQLiteCursorStore) GetCursor(ctx context.Context, groupID entmoot.GroupID, clientID string) (Cursor, error) {
	if clientID == "" {
		return Cursor{}, ErrInvalidClient
	}
	return scanCursor(s.db.QueryRowContext(ctx, selectCursor, groupID[:], clientID))
}

// ReplaceCursor implements CursorStore in one statement, so nothing is held
// while the caller compares positions.
func (s *SQLiteCursorStore) ReplaceCursor(ctx context.Context, groupID entmoot.GroupID, clientID string, current, next Cursor) (bool, error) {
	if clientID == "" {
		return false, ErrInvalidClient
	}
	args := []any{
		next.MessageID[:], next.TimestampMS, time.Now().UnixMilli(), next.Number.Seq, next.Number.Store, next.MessageID[:],
		groupID[:], clientID,
	}
	query := `
INSERT INTO mailbox_cursors
  (message_id, timestamp_ms, updated_at_ms, arrival_seq, arrival_store, arrival_message_id, group_id, client_id)
VALUES (?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(group_id, client_id) DO NOTHING`
	if current != (Cursor{}) {
		query = `
UPDATE mailbox_cursors SET
  message_id = ?, timestamp_ms = ?, updated_at_ms = ?,
  arrival_seq = ?, arrival_store = ?, arrival_message_id = ?
WHERE group_id = ? AND client_id = ?
  AND message_id = ? AND timestamp_ms = ? AND ` + cursorSeq + ` = ? AND ` + cursorStoreID + ` = ?`
		args = append(args, current.MessageID[:], current.TimestampMS, current.Number.Seq, current.Number.Store)
	}
	result, err := s.db.ExecContext(ctx, query, args...)
	if err != nil {
		return false, fmt.Errorf("mailbox: replace cursor: %w", err)
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("mailbox: replace cursor: %w", err)
	}
	return changed == 1, nil
}

// Close implements CursorStore.
func (s *SQLiteCursorStore) Close() error {
	var err error
	s.once.Do(func() {
		if _, checkpointErr := s.db.Exec("PRAGMA wal_checkpoint(TRUNCATE);"); checkpointErr != nil {
			err = fmt.Errorf("mailbox: wal_checkpoint: %w", checkpointErr)
			return
		}
		if closeErr := s.db.Close(); closeErr != nil {
			err = fmt.Errorf("mailbox: close sqlite: %w", closeErr)
		}
	})
	return err
}

const (
	cursorSeq     = `CASE WHEN arrival_message_id = message_id THEN arrival_seq ELSE 0 END`
	cursorStoreID = `CASE WHEN arrival_message_id = message_id THEN arrival_store ELSE '' END`
)

const selectCursor = `
SELECT message_id, timestamp_ms, ` + cursorSeq + `, ` + cursorStoreID + `
FROM mailbox_cursors
WHERE group_id = ? AND client_id = ?`

// scanCursor reads the row of selectCursor, a zero Cursor when there is none.
func scanCursor(row *sql.Row) (Cursor, error) {
	var messageID []byte
	var cursor Cursor
	if err := row.Scan(&messageID, &cursor.TimestampMS, &cursor.Number.Seq, &cursor.Number.Store); errors.Is(err, sql.ErrNoRows) {
		return Cursor{}, nil
	} else if err != nil {
		return Cursor{}, fmt.Errorf("mailbox: get cursor: %w", err)
	}
	var err error
	if cursor.MessageID, err = messageIDFromBytes(messageID); err != nil {
		return Cursor{}, err
	}
	return cursor, nil
}

func messageIDFromBytes(raw []byte) (entmoot.MessageID, error) {
	var id entmoot.MessageID
	if len(raw) != len(id) {
		return id, fmt.Errorf("mailbox: invalid cursor message id length %d", len(raw))
	}
	copy(id[:], raw)
	return id, nil
}
