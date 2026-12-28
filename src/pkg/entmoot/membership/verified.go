package membership

import (
	"context"
	"crypto/sha256"
	"database/sql"
)

// verifiedRows remembers which stored rows passed verification in an earlier
// Open, by a digest of their bytes. Checking the encoding and signatures of a
// whole group again on every start takes most of a start's time, and more with
// every checkpoint. A row that changed has another digest and is verified again.
//
// It guards against damage, not against somebody who can write to the store:
// they could write to the identity beside it as well.
type verifiedRows struct {
	// known holds the digests from earlier opens, true once a row had it.
	known map[[sha256.Size]byte]bool
	added [][sha256.Size]byte
	// err is why the digests could not be read. They only save time, so then
	// every row is verified as if none were known.
	err error
}

// verifiedDomain belongs to what a digest vouches for: the rules in
// VerifyCheckpoint, VerifyRecord and verifyWindowLocked, the projection rules
// (Project) that a window is checked with, how CheckpointDelta.onto rebuilds a
// checkpoint, and the fields the types encode. Change it with any of them, so
// that every stored row is verified once more. A change under which every row
// that passed still passes, such as a new optional field, does not need it.
const verifiedDomain = "entmoot/membership-verified/v1\x00"

// deltaRow is the kind of a checkpoint stored as a delta.
const deltaRow = "checkpoint-delta"

func verifiedDigest(kind string, raw []byte) [sha256.Size]byte {
	hash := sha256.New()
	hash.Write([]byte(verifiedDomain))
	hash.Write([]byte(kind))
	hash.Write([]byte{0})
	hash.Write(raw)
	return [sha256.Size]byte(hash.Sum(nil))
}

func loadVerifiedRows(ctx context.Context, db *sql.DB) *verifiedRows {
	v := &verifiedRows{known: make(map[[sha256.Size]byte]bool)}
	v.err = v.load(ctx, db)
	return v
}

func (v *verifiedRows) load(ctx context.Context, db *sql.DB) error {
	if _, err := db.ExecContext(ctx,
		`CREATE TABLE IF NOT EXISTS membership_verified (digest BLOB PRIMARY KEY) WITHOUT ROWID;`); err != nil {
		return err
	}
	rows, err := db.QueryContext(ctx, `SELECT digest FROM membership_verified;`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var raw sql.RawBytes
		if err := rows.Scan(&raw); err != nil {
			return err
		}
		var digest [sha256.Size]byte
		copy(digest[:], raw)
		v.known[digest] = false
	}
	return rows.Err()
}

// remember counts a row as passed without a check: for one made from rows that
// passed in this Open.
func (v *verifiedRows) remember(kind string, raw []byte) {
	v.added = append(v.added, verifiedDigest(kind, raw))
}

// check runs verify unless a row of this kind with these bytes passed before.
func (v *verifiedRows) check(kind string, raw []byte, verify func() error) error {
	digest := verifiedDigest(kind, raw)
	if _, ok := v.known[digest]; ok {
		v.known[digest] = true
		return nil
	}
	if err := verify(); err != nil {
		return err
	}
	v.added = append(v.added, digest)
	return nil
}

// save stores the digests of the rows that passed, and drops those no row has
// any more. Only a process that holds the writer lease may call it.
func (v *verifiedRows) save(ctx context.Context, db *sql.DB) error {
	if v.err != nil {
		return v.err
	}
	var gone [][sha256.Size]byte
	for digest, used := range v.known {
		if !used {
			gone = append(gone, digest)
		}
	}
	if len(v.added) == 0 && len(gone) == 0 {
		return nil
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, change := range []struct {
		query   string
		digests [][sha256.Size]byte
	}{
		{`INSERT OR IGNORE INTO membership_verified (digest) VALUES (?);`, v.added},
		{`DELETE FROM membership_verified WHERE digest = ?;`, gone},
	} {
		statement, err := tx.PrepareContext(ctx, change.query)
		if err != nil {
			return err
		}
		defer statement.Close()
		for _, digest := range change.digests {
			if _, err := statement.ExecContext(ctx, digest[:]); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}
