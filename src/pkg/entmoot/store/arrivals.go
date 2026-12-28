package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"entmoot/pkg/entmoot"
)

// Arrival is a stored message with the number this node gave it on arrival.
type Arrival struct {
	Seq     int64
	Message entmoot.Message
}

// ArrivalReader reads messages in the order this node stored them. A message
// that sync brings late has an old date but the highest number, so a reader
// that remembers a number misses nothing. Numbers are local to one store, grow,
// and are never given twice, also not after a prune.
type ArrivalReader interface {
	// ArrivalsAfter returns the messages numbered above seq, lowest first.
	// limit <= 0 means no limit.
	ArrivalsAfter(ctx context.Context, groupID entmoot.GroupID, seq int64, limit int) ([]Arrival, error)

	// CountArrivalsAfter returns how many messages ArrivalsAfter would without
	// a limit.
	CountArrivalsAfter(ctx context.Context, groupID entmoot.GroupID, seq int64) (int, error)

	// ArrivalPosition returns the number to continue after for a reader whose
	// last message was id, dated timestampMS. seq is the number it remembers, 0
	// if none, and counts only once the message is gone. Without a usable number
	// the date decides, and messages of the same date are read again.
	ArrivalPosition(ctx context.Context, groupID entmoot.GroupID, id entmoot.MessageID, seq, timestampMS int64) (int64, error)
}

// arrivalSchema numbers the messages. Triggers do it, so an older binary that
// writes to the same store numbers its messages too. AUTOINCREMENT keeps a
// number from being used again. Messages from before the table are numbered by
// date, in the transaction that creates the triggers: one stored in between
// would get a number below theirs.
const arrivalSchema = `
BEGIN IMMEDIATE;
CREATE TABLE IF NOT EXISTS message_arrivals (
  seq        INTEGER PRIMARY KEY AUTOINCREMENT,
  message_id BLOB NOT NULL UNIQUE
);
INSERT INTO message_arrivals (message_id)
  SELECT message_id FROM messages
  WHERE message_id NOT IN (SELECT message_id FROM message_arrivals)
  ORDER BY timestamp_ms, author_member_id, message_id;
CREATE TRIGGER IF NOT EXISTS messages_arrival_insert
AFTER INSERT ON messages
BEGIN
  INSERT INTO message_arrivals (message_id) VALUES (NEW.message_id);
END;
CREATE TRIGGER IF NOT EXISTS messages_arrival_delete
AFTER DELETE ON messages
BEGIN
  DELETE FROM message_arrivals WHERE message_id = OLD.message_id;
END;
COMMIT;
`

// ensureArrivals applies arrivalSchema once. It looks first, because applying it
// takes the write lock and opening a store must not wait for another writer.
// After an error the caller must close db: the transaction may still be open.
func ensureArrivals(db *sql.DB) error {
	var triggers int
	if err := db.QueryRow(`
		SELECT count(*) FROM sqlite_master
		WHERE type = 'trigger' AND name IN ('messages_arrival_insert', 'messages_arrival_delete');`,
	).Scan(&triggers); err != nil {
		return fmt.Errorf("store: look for arrival numbers: %w", err)
	}
	if triggers == 2 {
		return nil
	}
	if _, err := db.Exec(arrivalSchema); err != nil {
		return fmt.Errorf("store: number messages: %w", err)
	}
	return nil
}

// ArrivalsAfter implements ArrivalReader.
func (s *SQLite) ArrivalsAfter(ctx context.Context, groupID entmoot.GroupID, seq int64, limit int) ([]Arrival, error) {
	db, exists, err := s.dbForExisting(groupID)
	if err != nil || !exists {
		return nil, err
	}
	if limit <= 0 {
		limit = -1
	}
	// CROSS JOIN makes SQLite walk the numbers, so a page reads only its rows.
	rows, err := db.QueryContext(ctx, `
		SELECT a.seq, m.canonical_bytes
		FROM message_arrivals a CROSS JOIN messages m ON m.message_id = a.message_id
		WHERE a.seq > ?
		ORDER BY a.seq
		LIMIT ?;`, seq, limit)
	if err != nil {
		return nil, fmt.Errorf("store: arrivals query: %w", err)
	}
	defer rows.Close()
	var out []Arrival
	for rows.Next() {
		var arrival Arrival
		var canonBytes []byte
		if err := rows.Scan(&arrival.Seq, &canonBytes); err != nil {
			return nil, fmt.Errorf("store: arrivals scan: %w", err)
		}
		if arrival.Message, err = decodeMessage(canonBytes); err != nil {
			return nil, err
		}
		out = append(out, arrival)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: arrivals iterate: %w", err)
	}
	return out, nil
}

// CountArrivalsAfter implements ArrivalReader.
func (s *SQLite) CountArrivalsAfter(ctx context.Context, groupID entmoot.GroupID, seq int64) (int, error) {
	db, exists, err := s.dbForExisting(groupID)
	if err != nil || !exists {
		return 0, err
	}
	var count int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM message_arrivals WHERE seq > ?;`, seq).Scan(&count); err != nil {
		return 0, fmt.Errorf("store: count arrivals: %w", err)
	}
	return count, nil
}

// ArrivalPosition implements ArrivalReader.
func (s *SQLite) ArrivalPosition(ctx context.Context, groupID entmoot.GroupID, id entmoot.MessageID, seq, timestampMS int64) (int64, error) {
	db, exists, err := s.dbForExisting(groupID)
	if err != nil || !exists {
		return 0, err
	}
	var held int64
	err = db.QueryRowContext(ctx, `SELECT seq FROM message_arrivals WHERE message_id = ?;`, id[:]).Scan(&held)
	if err == nil {
		return held, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return 0, fmt.Errorf("store: arrival of message: %w", err)
	}
	var highest int64
	if err := db.QueryRowContext(ctx,
		`SELECT coalesce(max(seq), 0) FROM sqlite_sequence WHERE name = 'message_arrivals';`,
	).Scan(&highest); err != nil {
		return 0, fmt.Errorf("store: highest arrival: %w", err)
	}
	// A number this store never gave comes from a store that was replaced.
	if seq > 0 && seq <= highest {
		return seq, nil
	}
	var first sql.NullInt64
	if err := db.QueryRowContext(ctx, `
		SELECT min(a.seq)
		FROM messages m JOIN message_arrivals a ON a.message_id = m.message_id
		WHERE m.group_id = ? AND m.timestamp_ms >= ?;`, groupID[:], timestampMS,
	).Scan(&first); err != nil {
		return 0, fmt.Errorf("store: arrival by date: %w", err)
	}
	if first.Valid {
		return first.Int64 - 1, nil
	}
	return highest, nil
}
