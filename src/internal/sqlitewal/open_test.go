package sqlitewal

import (
	"database/sql"
	"net/url"
	"path/filepath"
	"testing"
	"time"
)

// Another process may be reading the file, not yet in WAL mode, at the moment
// it is switched.
func TestOpenWaitsForTheSwitchToWAL(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.db")
	other, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	other.SetMaxOpenConns(1)
	if _, err := other.Exec(`CREATE TABLE a (x); INSERT INTO a VALUES (1); BEGIN; SELECT * FROM a;`); err != nil {
		t.Fatal(err)
	}
	direct, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(100)&_pragma=journal_mode(WAL)")
	if err != nil {
		t.Fatal(err)
	}
	if err := direct.Ping(); !busy(err) {
		t.Fatalf("fixture: the file is not in the way: %v", err)
	}
	_ = direct.Close()

	go func() {
		time.Sleep(200 * time.Millisecond)
		_, _ = other.Exec(`COMMIT;`)
	}()
	db, err := Open(path, url.Values{"_pragma": {"busy_timeout(100)"}})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var mode string
	if err := db.QueryRow(`PRAGMA journal_mode;`).Scan(&mode); err != nil || mode != "wal" {
		t.Fatalf("journal mode %q, %v", mode, err)
	}
}
