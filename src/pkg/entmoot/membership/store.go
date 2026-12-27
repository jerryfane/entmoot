package membership

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sync"

	"entmoot/internal/sqlitewal"
	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/canonical"

	"golang.org/x/sys/unix"
	_ "modernc.org/sqlite"
)

const (
	storeFileName   = "membership.sqlite"
	lockFileName    = "membership.writer.lock"
	legacyDBName    = "roster.sqlite"
	schemaVersion   = 1
	legacyJSONLName = "roster.jsonl"
	// deltaSchemaVersion marks a store that holds checkpoints as deltas, which
	// versions up to v1.5.121 cannot read.
	deltaSchemaVersion = 2
)

// ErrWriterActive means another process holds this group's writer lease.
var ErrWriterActive = errors.New("membership: writer already active")

const storeSchema = `
CREATE TABLE IF NOT EXISTS membership_meta (
  group_id       BLOB PRIMARY KEY,
  schema_version INTEGER NOT NULL,
  canonical_id   BLOB NOT NULL
);
CREATE TABLE IF NOT EXISTS membership_checkpoints (
  checkpoint_id   BLOB PRIMARY KEY,
  group_id        BLOB NOT NULL,
  sequence        INTEGER NOT NULL,
  previous_id     BLOB,
  timestamp_ms    INTEGER NOT NULL,
  canonical       INTEGER NOT NULL,
  canonical_bytes BLOB NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_membership_checkpoints_seq
  ON membership_checkpoints(group_id, sequence);
-- Checkpoints stored as what changed since the previous one (CheckpointDelta).
-- A checkpoint is in this table or in membership_checkpoints, never in both.
CREATE TABLE IF NOT EXISTS membership_deltas (
  checkpoint_id BLOB PRIMARY KEY,
  group_id      BLOB NOT NULL,
  sequence      INTEGER NOT NULL,
  delta         BLOB NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_membership_deltas_seq
  ON membership_deltas(group_id, sequence);
CREATE TABLE IF NOT EXISTS membership_records (
  record_id         BLOB PRIMARY KEY,
  group_id          BLOB NOT NULL,
  kind              TEXT NOT NULL,
  subject_member_id BLOB,
  timestamp_ms      INTEGER NOT NULL,
  canonical_bytes   BLOB NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_membership_records_ts
  ON membership_records(group_id, timestamp_ms);
CREATE TABLE IF NOT EXISTS membership_history (
  record_id         BLOB PRIMARY KEY,
  group_id          BLOB NOT NULL,
  kind              TEXT NOT NULL,
  subject_member_id BLOB,
  timestamp_ms      INTEGER NOT NULL,
  canonical_bytes   BLOB NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_membership_history_ts
  ON membership_history(group_id, timestamp_ms);
CREATE TABLE IF NOT EXISTS membership_windows (
  checkpoint_id BLOB PRIMARY KEY,
  group_id      BLOB NOT NULL,
  window        BLOB NOT NULL
);
`

// writerLease is the single-writer guard: one process at a time may mutate a
// group's membership store, so an offline command cannot race the daemon.
type writerLease struct {
	mu   sync.Mutex
	path string
	file *os.File
}

func (l *writerLease) claim() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file != nil {
		return nil
	}
	f, err := os.OpenFile(l.path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("membership: open writer lock %q: %w", l.path, err)
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
			return fmt.Errorf("%w for %q", ErrWriterActive, l.path)
		}
		return fmt.Errorf("membership: lock writer %q: %w", l.path, err)
	}
	l.file = f
	return nil
}

func (l *writerLease) close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file == nil {
		return nil
	}
	f := l.file
	l.file = nil
	unlockErr := unix.Flock(int(f.Fd()), unix.LOCK_UN)
	closeErr := f.Close()
	if unlockErr != nil {
		return fmt.Errorf("membership: unlock writer %q: %w", l.path, unlockErr)
	}
	if closeErr != nil {
		return fmt.Errorf("membership: close writer lock %q: %w", l.path, closeErr)
	}
	return nil
}

func groupDir(root string, groupID entmoot.GroupID) (string, error) {
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return "", fmt.Errorf("membership: resolve root %q: %w", root, err)
	}
	return filepath.Join(absRoot, "groups", groupID.DirName()), nil
}

// Exists reports whether groupID has a committed membership store. A store
// that cannot be read counts as absent here; Open reports that failure.
func Exists(root string, groupID entmoot.GroupID) bool {
	dir, err := groupDir(root, groupID)
	if err != nil {
		return false
	}
	committed, err := storeCommitted(filepath.Join(dir, storeFileName), groupID)
	return committed && err == nil
}

// storeCommitted reports whether the store at path holds groupID's committed
// membership, telling a missing one (false, nil) from one it could not read
// (an error).
func storeCommitted(path string, groupID entmoot.GroupID) (bool, error) {
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		return false, nil
	} else if err != nil {
		return false, fmt.Errorf("membership: stat %q: %w", path, err)
	}
	q := url.Values{}
	q.Set("mode", "ro")
	// Match ordinary store connections: concurrent cold readers can briefly
	// contend while SQLite opens/checkpoints WAL files. Busy is not absence.
	q.Add("_pragma", "busy_timeout(100)")
	db, err := sql.Open("sqlite", "file:"+path+"?"+q.Encode())
	if err != nil {
		return false, fmt.Errorf("membership: open sqlite %q: %w", path, err)
	}
	defer db.Close()
	// A precreated file without the schema is a store that was never committed.
	var one int
	err = db.QueryRow(`SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'membership_meta';`).Scan(&one)
	if err == nil {
		err = db.QueryRow(`SELECT 1 FROM membership_meta WHERE group_id = ?;`, groupID[:]).Scan(&one)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("membership: probe %q: %w", path, err)
	}
	return true, nil
}

// LegacyExists reports whether groupID still has only the linear roster chain,
// which means it awaits its first checkpoint.
func LegacyExists(root string, groupID entmoot.GroupID) bool {
	dir, err := groupDir(root, groupID)
	if err != nil {
		return false
	}
	for _, name := range []string{legacyDBName, legacyJSONLName} {
		if info, err := os.Stat(filepath.Join(dir, name)); err == nil && !info.IsDir() && info.Size() > 0 {
			return true
		}
	}
	return false
}

func openStoreDB(path string) (*sql.DB, error) {
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		f, createErr := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if createErr != nil && !errors.Is(createErr, os.ErrExist) {
			return nil, fmt.Errorf("membership: precreate %q: %w", path, createErr)
		}
		if f != nil {
			if err := f.Close(); err != nil {
				return nil, fmt.Errorf("membership: close precreate %q: %w", path, err)
			}
		}
	} else if err != nil {
		return nil, fmt.Errorf("membership: stat %q: %w", path, err)
	}
	q := url.Values{}
	q.Set("mode", "rw")
	q.Add("_pragma", "synchronous(FULL)")
	q.Add("_pragma", "busy_timeout(100)")
	db, err := sqlitewal.Open("file:" + path + "?" + q.Encode())
	if err != nil {
		return nil, fmt.Errorf("membership: open sqlite %q: %w", path, err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if _, err := db.Exec(storeSchema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("membership: apply schema: %w", err)
	}
	return db, nil
}

type storedState struct {
	checkpoints []Checkpoint
	records     []Record
	history     []Record
	windows     []storedWindow
	verified    *verifiedRows
	canonicalID entmoot.RosterEntryID
	present     bool
}

func loadStore(ctx context.Context, db *sql.DB, groupID entmoot.GroupID) (storedState, error) {
	var out storedState
	var canonicalID []byte
	var version int
	err := db.QueryRowContext(ctx,
		`SELECT schema_version, canonical_id FROM membership_meta WHERE group_id = ?;`, groupID[:],
	).Scan(&version, &canonicalID)
	if errors.Is(err, sql.ErrNoRows) {
		return out, nil
	}
	if err != nil {
		return out, fmt.Errorf("membership: read metadata: %w", err)
	}
	if version != schemaVersion && version != deltaSchemaVersion {
		return out, fmt.Errorf("membership: store schema version %d, want %d or %d", version, schemaVersion, deltaSchemaVersion)
	}
	if len(canonicalID) != len(out.canonicalID) {
		return out, errors.New("membership: stored canonical checkpoint id is malformed")
	}
	copy(out.canonicalID[:], canonicalID)
	out.present = true

	out.verified = loadVerifiedRows(ctx, db)

	// In order of sequence, so that a delta comes after the one it builds on.
	checkpointRows, err := db.QueryContext(ctx, `
		SELECT sequence, 0, canonical_bytes FROM membership_checkpoints WHERE group_id = ?
		UNION ALL
		SELECT sequence, 1, delta FROM membership_deltas WHERE group_id = ?
		ORDER BY 1;`, groupID[:], groupID[:])
	if err != nil {
		return out, fmt.Errorf("membership: read checkpoints: %w", err)
	}
	defer checkpointRows.Close()
	byID := make(map[entmoot.RosterEntryID]Checkpoint)
	for checkpointRows.Next() {
		var sequence int64
		var isDelta bool
		var raw []byte
		if err := checkpointRows.Scan(&sequence, &isDelta, &raw); err != nil {
			return out, fmt.Errorf("membership: scan checkpoint: %w", err)
		}
		var cp Checkpoint
		if isDelta {
			cp, err = decodeStoredDelta(raw, byID, out.verified)
		} else {
			cp, err = decodeStoredCheckpoint(raw, out.verified)
		}
		if err != nil {
			return out, err
		}
		byID[cp.ID] = cp
		out.checkpoints = append(out.checkpoints, cp)
	}
	if err := checkpointRows.Err(); err != nil {
		return out, fmt.Errorf("membership: iterate checkpoints: %w", err)
	}

	if out.records, err = loadRecords(ctx, db, groupID, "membership_records", out.verified); err != nil {
		return out, err
	}
	if out.history, err = loadRecords(ctx, db, groupID, "membership_history", out.verified); err != nil {
		return out, err
	}
	if out.windows, err = loadWindows(ctx, db, groupID); err != nil {
		return out, err
	}
	return out, nil
}

func decodeStoredCheckpoint(raw []byte, verified *verifiedRows) (Checkpoint, error) {
	var cp Checkpoint
	if err := json.Unmarshal(raw, &cp); err != nil {
		return Checkpoint{}, fmt.Errorf("membership: decode checkpoint: %w", err)
	}
	if err := verified.check("checkpoint", raw, func() error {
		if err := verifyStoredBytes(cp, raw); err != nil {
			return err
		}
		return VerifyCheckpoint(cp)
	}); err != nil {
		return Checkpoint{}, fmt.Errorf("membership: stored checkpoint %s: %w", cp.ID, err)
	}
	return cp, nil
}

// decodeStoredDelta rebuilds a checkpoint from its delta and the earlier ones.
// That the delta's own bytes passed before is enough to trust the result: they
// name the previous checkpoint by the hash of its contents, and that one was
// verified in its turn.
func decodeStoredDelta(raw []byte, earlier map[entmoot.RosterEntryID]Checkpoint, verified *verifiedRows) (Checkpoint, error) {
	var delta CheckpointDelta
	if err := json.Unmarshal(raw, &delta); err != nil {
		return Checkpoint{}, fmt.Errorf("membership: decode checkpoint delta: %w", err)
	}
	previous, ok := earlier[delta.Checkpoint.Previous]
	if !ok {
		return Checkpoint{}, fmt.Errorf("membership: stored checkpoint %s: %w", delta.Checkpoint.ID, ErrUnknownPrevious)
	}
	cp := delta.onto(previous)
	if err := verified.check(deltaRow, raw, func() error {
		if err := verifyStoredBytes(delta, raw); err != nil {
			return err
		}
		return VerifyCheckpoint(cp)
	}); err != nil {
		return Checkpoint{}, fmt.Errorf("membership: stored checkpoint %s: %w", cp.ID, err)
	}
	return cp, nil
}

// loadRecords reads one record table: the live records, or the history of
// retired ones. table is one of those two constant names, never input.
func loadRecords(ctx context.Context, db *sql.DB, groupID entmoot.GroupID, table string, verified *verifiedRows) ([]Record, error) {
	rows, err := db.QueryContext(ctx,
		`SELECT canonical_bytes FROM `+table+` WHERE group_id = ? ORDER BY timestamp_ms;`, groupID[:])
	if err != nil {
		return nil, fmt.Errorf("membership: read %s: %w", table, err)
	}
	defer rows.Close()
	var out []Record
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, fmt.Errorf("membership: scan %s: %w", table, err)
		}
		var rec Record
		if err := json.Unmarshal(raw, &rec); err != nil {
			return nil, fmt.Errorf("membership: decode %s: %w", table, err)
		}
		if err := verified.check("record", raw, func() error {
			if err := verifyStoredBytes(rec, raw); err != nil {
				return err
			}
			return VerifyRecord(rec)
		}); err != nil {
			return nil, fmt.Errorf("membership: %s %s: %w", table, rec.ID, err)
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("membership: iterate %s: %w", table, err)
	}
	return out, nil
}

// verifyStoredBytes re-encodes a decoded row and compares it to what was
// stored, so silent corruption of the store is caught on load rather than
// being projected into membership.
func verifyStoredBytes(value any, raw []byte) error {
	encoded, err := canonical.Encode(value)
	if err != nil {
		return fmt.Errorf("re-encode: %w", err)
	}
	if !bytes.Equal(encoded, raw) {
		return errors.New("stored bytes are corrupt")
	}
	return nil
}

func insertRecordTx(ctx context.Context, tx *sql.Tx, rec Record) error {
	encoded, err := canonical.Encode(rec)
	if err != nil {
		return fmt.Errorf("membership: encode record: %w", err)
	}
	var subject []byte
	if id, err := rec.SubjectMemberID(); err == nil {
		subject = id[:]
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT OR IGNORE INTO membership_records
		  (record_id, group_id, kind, subject_member_id, timestamp_ms, canonical_bytes)
		VALUES (?, ?, ?, ?, ?, ?);`,
		rec.ID[:], rec.GroupID[:], string(rec.Kind), subject, rec.Timestamp, encoded,
	); err != nil {
		return fmt.Errorf("membership: insert record: %w", err)
	}
	return nil
}

func insertCheckpointTx(ctx context.Context, tx *sql.Tx, cp Checkpoint, isCanonical bool) error {
	encoded, err := canonical.Encode(cp)
	if err != nil {
		return fmt.Errorf("membership: encode checkpoint: %w", err)
	}
	var previous []byte
	if cp.Previous != (entmoot.RosterEntryID{}) {
		previous = cp.Previous[:]
	}
	canonicalFlag := 0
	if isCanonical {
		canonicalFlag = 1
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO membership_checkpoints
		  (checkpoint_id, group_id, sequence, previous_id, timestamp_ms, canonical, canonical_bytes)
		VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(checkpoint_id) DO UPDATE SET canonical = excluded.canonical;`,
		cp.ID[:], cp.GroupID[:], int64(cp.Sequence), previous, cp.Timestamp, canonicalFlag, encoded,
	); err != nil {
		return fmt.Errorf("membership: insert checkpoint: %w", err)
	}
	return nil
}

func setCanonicalTx(ctx context.Context, tx *sql.Tx, groupID entmoot.GroupID, id entmoot.RosterEntryID) error {
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO membership_meta (group_id, schema_version, canonical_id)
		VALUES (?, ?, ?)
		ON CONFLICT(group_id) DO UPDATE SET canonical_id = excluded.canonical_id;`,
		groupID[:], schemaVersion, id[:],
	); err != nil {
		return fmt.Errorf("membership: set canonical checkpoint: %w", err)
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE membership_checkpoints SET canonical = CASE WHEN checkpoint_id = ? THEN 1 ELSE 0 END WHERE group_id = ?;`,
		id[:], groupID[:],
	); err != nil {
		return fmt.Errorf("membership: mark canonical checkpoint: %w", err)
	}
	return nil
}

// retireRecordsThroughTx moves the records a checkpoint covers, inclusive of
// its own timestamp, out of the live set and into history: a checkpoint
// accounts for every record up to and including the newest one it folded in.
func retireRecordsThroughTx(ctx context.Context, tx *sql.Tx, groupID entmoot.GroupID, timestamp int64) error {
	if _, err := tx.ExecContext(ctx, `
		INSERT OR IGNORE INTO membership_history
		  (record_id, group_id, kind, subject_member_id, timestamp_ms, canonical_bytes)
		SELECT record_id, group_id, kind, subject_member_id, timestamp_ms, canonical_bytes
		FROM membership_records WHERE group_id = ? AND timestamp_ms <= ?;`, groupID[:], timestamp,
	); err != nil {
		return fmt.Errorf("membership: keep retired records: %w", err)
	}
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM membership_records WHERE group_id = ? AND timestamp_ms <= ?;`, groupID[:], timestamp,
	); err != nil {
		return fmt.Errorf("membership: retire records: %w", err)
	}
	return nil
}

func deleteCheckpointTx(ctx context.Context, tx *sql.Tx, id entmoot.RosterEntryID) error {
	for _, table := range []string{"membership_checkpoints", "membership_deltas"} {
		if _, err := tx.ExecContext(ctx, `DELETE FROM `+table+` WHERE checkpoint_id = ?;`, id[:]); err != nil {
			return fmt.Errorf("membership: delete checkpoint: %w", err)
		}
	}
	return nil
}

// storeDeltaTx stores a checkpoint as its delta to the previous one, in place
// of the whole checkpoint if that is stored. It returns the stored delta, or
// nil if the checkpoint has to be stored whole: a delta is of no use unless the
// store holds the previous checkpoint, which this process may only remember,
// and unless exactly this checkpoint can be rebuilt from it.
func storeDeltaTx(ctx context.Context, tx *sql.Tx, previous, cp Checkpoint) ([]byte, error) {
	var held bool
	if err := tx.QueryRowContext(ctx, `
		SELECT EXISTS (SELECT 1 FROM membership_checkpoints WHERE checkpoint_id = ?1)
		    OR EXISTS (SELECT 1 FROM membership_deltas WHERE checkpoint_id = ?1);`, previous.ID[:],
	).Scan(&held); err != nil {
		return nil, fmt.Errorf("membership: look up previous checkpoint: %w", err)
	}
	if !held {
		return nil, nil
	}
	raw, err := canonical.Encode(diffCheckpoint(previous, cp))
	if err != nil {
		return nil, fmt.Errorf("membership: encode checkpoint delta: %w", err)
	}
	if same, err := rebuilds(raw, previous, cp); err != nil || !same {
		return nil, err
	}
	for _, change := range []struct {
		query string
		args  []any
	}{
		{`INSERT OR IGNORE INTO membership_deltas (checkpoint_id, group_id, sequence, delta) VALUES (?, ?, ?, ?);`,
			[]any{cp.ID[:], cp.GroupID[:], int64(cp.Sequence), raw}},
		{`DELETE FROM membership_checkpoints WHERE checkpoint_id = ?;`, []any{cp.ID[:]}},
		{`UPDATE membership_meta SET schema_version = ? WHERE group_id = ?;`, []any{deltaSchemaVersion, cp.GroupID[:]}},
	} {
		if _, err := tx.ExecContext(ctx, change.query, change.args...); err != nil {
			return nil, fmt.Errorf("membership: store checkpoint delta: %w", err)
		}
	}
	return raw, nil
}

// rebuilds reports whether the stored delta gives cp again. It compares what
// canonical.Encode starts from, which is much cheaper than the encoding.
func rebuilds(raw []byte, previous, cp Checkpoint) (bool, error) {
	var delta CheckpointDelta
	if err := json.Unmarshal(raw, &delta); err != nil {
		return false, fmt.Errorf("membership: decode checkpoint delta: %w", err)
	}
	got, err := json.Marshal(delta.onto(previous))
	if err != nil {
		return false, fmt.Errorf("membership: encode checkpoint: %w", err)
	}
	want, err := json.Marshal(cp)
	if err != nil {
		return false, fmt.Errorf("membership: encode checkpoint: %w", err)
	}
	return bytes.Equal(got, want), nil
}

// storeAsDeltas converts a store of an earlier version: checkpoints stored
// whole although the previous one is held become deltas, all or none of them.
// Only a process that holds the writer lease may call it. checkpoints are the
// verified ones of this store, so their deltas are remembered as verified.
func storeAsDeltas(ctx context.Context, db *sql.DB, checkpoints map[entmoot.RosterEntryID]Checkpoint, verified *verifiedRows) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("membership: begin conversion: %w", err)
	}
	defer tx.Rollback()
	whole, err := wholeCheckpointsTx(ctx, tx)
	if err != nil {
		return err
	}
	var converted [][]byte
	for _, id := range whole {
		cp, ok := checkpoints[id]
		if !ok {
			continue
		}
		previous, ok := checkpoints[cp.Previous]
		if !ok {
			continue
		}
		raw, err := storeDeltaTx(ctx, tx, previous, cp)
		if err != nil {
			return err
		}
		if raw != nil {
			converted = append(converted, raw)
		}
	}
	if len(converted) == 0 {
		return nil
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("membership: commit conversion: %w", err)
	}
	for _, raw := range converted {
		verified.remember(deltaRow, raw)
	}
	return nil
}

func wholeCheckpointsTx(ctx context.Context, tx *sql.Tx) ([]entmoot.RosterEntryID, error) {
	rows, err := tx.QueryContext(ctx, `SELECT checkpoint_id FROM membership_checkpoints WHERE previous_id IS NOT NULL;`)
	if err != nil {
		return nil, fmt.Errorf("membership: list checkpoints: %w", err)
	}
	defer rows.Close()
	var out []entmoot.RosterEntryID
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, fmt.Errorf("membership: scan checkpoint id: %w", err)
		}
		var id entmoot.RosterEntryID
		copy(id[:], raw)
		out = append(out, id)
	}
	return out, rows.Err()
}

// shrinkStore gives the file's unused pages back once they are more than a
// quarter of it, as after a conversion. SQLite would only keep them for later.
func shrinkStore(ctx context.Context, db *sql.DB) error {
	var unused, pages int64
	if err := db.QueryRowContext(ctx,
		`SELECT freelist_count, page_count FROM pragma_freelist_count, pragma_page_count;`,
	).Scan(&unused, &pages); err != nil {
		return fmt.Errorf("membership: count unused pages: %w", err)
	}
	if unused*4 <= pages {
		return nil
	}
	if _, err := db.ExecContext(ctx, `VACUUM;`); err != nil {
		return fmt.Errorf("membership: shrink store: %w", err)
	}
	// A reader that is in the way is reported in the row, not as an error.
	var busy, logged, moved int
	if err := db.QueryRowContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE);`).Scan(&busy, &logged, &moved); err != nil {
		return fmt.Errorf("membership: shrink store: %w", err)
	}
	if busy != 0 {
		return errors.New("membership: shrink store: another process is reading it, so the files shrink at a later checkpoint")
	}
	return nil
}

// storeWholeTx replaces a checkpoint's delta, if it is stored as one, by the
// whole checkpoint: the one it builds on is about to go. That is never the one
// before the canonical checkpoint, so cp is not canonical.
func storeWholeTx(ctx context.Context, tx *sql.Tx, cp Checkpoint) error {
	result, err := tx.ExecContext(ctx, `DELETE FROM membership_deltas WHERE checkpoint_id = ?;`, cp.ID[:])
	if err != nil {
		return fmt.Errorf("membership: replace checkpoint delta: %w", err)
	}
	if n, err := result.RowsAffected(); err != nil || n == 0 {
		return err
	}
	return insertCheckpointTx(ctx, tx, cp, false)
}
