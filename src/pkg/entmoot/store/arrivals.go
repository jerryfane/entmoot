package store

import (
	"context"
	"database/sql"
	"fmt"

	"entmoot/pkg/entmoot"
)

// Arrival is a stored message with the number this node gave it on arrival.
type Arrival struct {
	ArrivalNumber
	Message entmoot.Message
}

// ArrivalNumber is a place in the arrival order of one store. A store that was
// deleted and filled again numbers from 1 again, so a number counts only
// together with the store that gave it. The zero value is no number.
type ArrivalNumber struct {
	Store string
	Seq   int64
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

	// GetArrival returns one message with its number, or ErrNotFound.
	GetArrival(ctx context.Context, groupID entmoot.GroupID, id entmoot.MessageID) (Arrival, error)

	// ArrivalPosition returns the seq to continue after for a reader that
	// remembers number. Without a number of this store it goes by the reader's
	// last message, id dated timestampMS, and rather gives a message again than
	// leaves one out.
	ArrivalPosition(ctx context.Context, groupID entmoot.GroupID, number ArrivalNumber, id entmoot.MessageID, timestampMS int64) (int64, error)
}

// arrivalSchema numbers the messages. Triggers do it, so an older binary that
// writes to the same store numbers its messages too. AUTOINCREMENT keeps a
// number from being used again. Messages from before the triggers are numbered
// by date, in the transaction that creates the triggers: one stored in between
// would get a number below theirs. upgraded_through is the highest number given
// that way. A second process that waited for the lock finds the work done.
const arrivalSchema = `
BEGIN IMMEDIATE;
CREATE TABLE IF NOT EXISTS message_arrivals (
  seq        INTEGER PRIMARY KEY AUTOINCREMENT,
  message_id BLOB NOT NULL UNIQUE
);
CREATE TABLE IF NOT EXISTS arrival_store (
  only_row         INTEGER PRIMARY KEY CHECK (only_row = 1),
  id               TEXT NOT NULL,
  upgraded_through INTEGER NOT NULL
);
INSERT INTO message_arrivals (message_id)
  SELECT message_id FROM messages
  WHERE NOT EXISTS (SELECT 1 FROM arrival_store)
  ORDER BY timestamp_ms, author_member_id, message_id;
INSERT INTO arrival_store (only_row, id, upgraded_through)
  SELECT 1, lower(hex(randomblob(16))), (SELECT coalesce(max(seq), 0) FROM message_arrivals)
  WHERE NOT EXISTS (SELECT 1 FROM arrival_store);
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

// selectArrivals starts at the numbers: CROSS JOIN keeps SQLite from starting
// at the messages, so a page reads only its own rows.
const selectArrivals = `
	SELECT s.id, a.seq, m.canonical_bytes
	FROM arrival_store s CROSS JOIN message_arrivals a CROSS JOIN messages m ON m.message_id = a.message_id `

func queryArrivals(ctx context.Context, db *sql.DB, where string, args ...any) ([]Arrival, error) {
	rows, err := db.QueryContext(ctx, selectArrivals+where, args...)
	if err != nil {
		return nil, fmt.Errorf("store: arrivals query: %w", err)
	}
	defer rows.Close()
	var out []Arrival
	for rows.Next() {
		var arrival Arrival
		var canonBytes []byte
		if err := rows.Scan(&arrival.Store, &arrival.Seq, &canonBytes); err != nil {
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

// ArrivalsAfter implements ArrivalReader.
func (s *SQLite) ArrivalsAfter(ctx context.Context, groupID entmoot.GroupID, seq int64, limit int) ([]Arrival, error) {
	db, exists, err := s.dbForExisting(groupID)
	if err != nil || !exists {
		return nil, err
	}
	if limit <= 0 {
		limit = -1
	}
	return queryArrivals(ctx, db, `WHERE a.seq > ? ORDER BY a.seq LIMIT ?;`, seq, limit)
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

// GetArrival implements ArrivalReader.
func (s *SQLite) GetArrival(ctx context.Context, groupID entmoot.GroupID, id entmoot.MessageID) (Arrival, error) {
	db, exists, err := s.dbForExisting(groupID)
	if err != nil {
		return Arrival{}, err
	}
	if !exists {
		return Arrival{}, ErrNotFound
	}
	found, err := queryArrivals(ctx, db, `WHERE a.message_id = ?;`, id[:])
	if err != nil {
		return Arrival{}, err
	}
	if len(found) == 0 {
		return Arrival{}, ErrNotFound
	}
	return found[0], nil
}

// ArrivalPosition implements ArrivalReader.
func (s *SQLite) ArrivalPosition(ctx context.Context, groupID entmoot.GroupID, number ArrivalNumber, id entmoot.MessageID, timestampMS int64) (int64, error) {
	db, exists, err := s.dbForExisting(groupID)
	if err != nil || !exists {
		return 0, err
	}
	var storeID string
	var upgradedThrough, highest int64
	if err := db.QueryRowContext(ctx, `
		SELECT id, upgraded_through,
		       (SELECT coalesce(max(seq), 0) FROM sqlite_sequence WHERE name = 'message_arrivals')
		FROM arrival_store;`,
	).Scan(&storeID, &upgradedThrough, &highest); err != nil {
		return 0, fmt.Errorf("store: arrival numbers: %w", err)
	}
	// The number counts even when the message is held under another one: then it
	// was pruned and came again, maybe after messages the reader has not seen.
	// It does not count when another message has it: then this store was restored
	// from a backup and gave the number a second time.
	if number.Store == storeID && number.Seq > 0 && number.Seq <= highest {
		var givenAgain bool
		if err := db.QueryRowContext(ctx, `
			SELECT EXISTS (SELECT 1 FROM message_arrivals WHERE seq = ? AND message_id <> ?);`, number.Seq, id[:],
		).Scan(&givenAgain); err != nil {
			return 0, fmt.Errorf("store: arrival number: %w", err)
		}
		if !givenAgain {
			return number.Seq, nil
		}
	}
	// What arrived after the upgrade the reader may not have seen, whatever the
	// date and whether or not its last message is still held.
	position, held, err := positionInDateOrder(ctx, db, id)
	if err != nil {
		return 0, err
	}
	if held {
		return min(position, upgradedThrough), nil
	}
	// The reader cannot have seen the messages dated later.
	var first sql.NullInt64
	if err := db.QueryRowContext(ctx, `
		SELECT min(a.seq)
		FROM messages m JOIN message_arrivals a ON a.message_id = m.message_id
		WHERE m.group_id = ? AND (m.timestamp_ms >= ? OR a.seq > ?);`, groupID[:], timestampMS, upgradedThrough,
	).Scan(&first); err != nil {
		return 0, fmt.Errorf("store: arrival by date: %w", err)
	}
	if first.Valid {
		return first.Int64 - 1, nil
	}
	return min(highest, upgradedThrough), nil
}

// positionInDateOrder places a reader without a number by its last message, and
// reports whether that is still held. An older version gave it the messages in
// the order of Range, so it has not seen the ones after id there, whatever their
// number.
func positionInDateOrder(ctx context.Context, db *sql.DB, id entmoot.MessageID) (position int64, held bool, err error) {
	arrivals, err := queryArrivals(ctx, db, `;`)
	if err != nil {
		return 0, false, err
	}
	messages := make([]entmoot.Message, len(arrivals))
	seqs := make(map[entmoot.MessageID]int64, len(arrivals))
	for i, arrival := range arrivals {
		messages[i] = arrival.Message
		seqs[arrival.Message.ID] = arrival.Seq
	}
	position, held = seqs[id]
	if !held {
		return 0, false, nil
	}
	ordered, err := topoOrder(messages)
	if err != nil {
		return 0, false, err
	}
	seen := false
	for _, message := range ordered {
		if seen {
			position = min(position, seqs[message.ID]-1)
		}
		seen = seen || message.ID == id
	}
	return position, true, nil
}
