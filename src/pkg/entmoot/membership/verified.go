package membership

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"fmt"
)

// verifiedRows remembers which stored rows passed verification in an earlier
// Open, by a digest of their bytes. Checking the encoding and signatures of a
// whole group again on every start takes most of a start's time, and more with
// every checkpoint. A row that changed has another digest and is verified again.
//
// It guards against damage, not against somebody who can write to the store:
// they could write to the identity beside it as well.
type verifiedRows struct {
	known map[[sha256.Size]byte]struct{}
	added [][sha256.Size]byte
}

// verifiedDomain belongs to the rules rows are verified by. Change it when they
// become stricter, so that every stored row is held to the new ones once.
const verifiedDomain = "entmoot/membership-verified/v1\x00"

func loadVerifiedRows(ctx context.Context, db *sql.DB) (*verifiedRows, error) {
	rows, err := db.QueryContext(ctx, `SELECT digest FROM membership_verified;`)
	if err != nil {
		return nil, fmt.Errorf("membership: read verified rows: %w", err)
	}
	defer rows.Close()
	out := &verifiedRows{known: make(map[[sha256.Size]byte]struct{})}
	for rows.Next() {
		var raw sql.RawBytes
		if err := rows.Scan(&raw); err != nil {
			return nil, fmt.Errorf("membership: scan verified rows: %w", err)
		}
		var digest [sha256.Size]byte
		copy(digest[:], raw)
		out.known[digest] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("membership: iterate verified rows: %w", err)
	}
	return out, nil
}

// check runs verify unless a row of this kind with these bytes passed before.
func (v *verifiedRows) check(kind string, raw []byte, verify func() error) error {
	hash := sha256.New()
	hash.Write([]byte(verifiedDomain))
	hash.Write([]byte(kind))
	hash.Write([]byte{0})
	hash.Write(raw)
	digest := [sha256.Size]byte(hash.Sum(nil))
	if _, ok := v.known[digest]; ok {
		return nil
	}
	if err := verify(); err != nil {
		return err
	}
	v.added = append(v.added, digest)
	return nil
}

func (v *verifiedRows) save(ctx context.Context, db *sql.DB) error {
	if len(v.added) == 0 {
		return nil
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	insert, err := tx.PrepareContext(ctx, `INSERT OR IGNORE INTO membership_verified (digest) VALUES (?);`)
	if err != nil {
		return err
	}
	defer insert.Close()
	for _, digest := range v.added {
		if _, err := insert.ExecContext(ctx, digest[:]); err != nil {
			return err
		}
	}
	return tx.Commit()
}
