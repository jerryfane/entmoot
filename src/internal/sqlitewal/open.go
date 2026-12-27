// Package sqlitewal opens SQLite databases in WAL mode.
package sqlitewal

import (
	"database/sql"
	"errors"
	"strings"
	"time"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

// maxWait is how long Open waits for others to let go of the file.
const maxWait = 5 * time.Second

// Open opens the database that dsn names in WAL mode, and connects to it.
//
// SQLite ignores busy_timeout while it switches a file to WAL. Two processes
// that open a new database at the same moment would otherwise fail one of them
// with "database is locked". The mode is kept in the file, so only the first
// connection has to wait like this.
func Open(dsn string) (*sql.DB, error) {
	separator := "?"
	if strings.Contains(dsn, "?") {
		separator = "&"
	}
	db, err := sql.Open("sqlite", dsn+separator+"_pragma=journal_mode(WAL)")
	if err != nil {
		return nil, err
	}
	deadline := time.Now().Add(maxWait)
	for wait := time.Millisecond; ; wait = min(2*wait, 50*time.Millisecond) {
		err := db.Ping()
		if err == nil {
			return db, nil
		}
		if !busy(err) || time.Now().After(deadline) {
			_ = db.Close()
			return nil, err
		}
		time.Sleep(wait)
	}
}

func busy(err error) bool {
	var failure *sqlite.Error
	return errors.As(err, &failure) && failure.Code()&0xff == sqlite3.SQLITE_BUSY
}
