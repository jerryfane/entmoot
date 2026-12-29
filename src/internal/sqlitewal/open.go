// Package sqlitewal opens SQLite databases in WAL mode.
package sqlitewal

import (
	"database/sql"
	"errors"
	"net/url"
	"strings"
	"time"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

// maxWait is how long Open waits for others to let go of the file.
const maxWait = 5 * time.Second

var uriEscaper = strings.NewReplacer("%", "%25", "?", "%3f", "#", "%23")

// FileURI is the address under which SQLite opens the file at path. Unescaped,
// SQLite cuts the path at a # and silently opens another file.
func FileURI(path string) string { return "file:" + uriEscaper.Replace(path) }

// Open opens the database file at path in WAL mode, with the driver's settings
// in params, and connects to it.
//
// SQLite ignores busy_timeout while it switches a file to WAL. Two processes
// that open a new database at the same moment would otherwise fail one of them
// with "database is locked". The mode is kept in the file, so only the first
// connection has to wait like this.
func Open(path string, params url.Values) (*sql.DB, error) {
	db, err := sql.Open("sqlite", FileURI(path)+"?"+params.Encode()+"&_pragma=journal_mode(WAL)")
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
