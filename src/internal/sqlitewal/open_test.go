package sqlitewal

import (
	"database/sql"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// Some characters of a path mean something else in the address SQLite opens. The
// data must not end up in another file.
func TestOpenUsesExactlyThePath(t *testing.T) {
	for _, name := range []string{"a#b", "a?b", "a%41b", "a b"} {
		t.Run(name, func(t *testing.T) {
			parent, err := os.MkdirTemp(t.TempDir(), "")
			if err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(parent, name, "x.db")
			if err := os.Mkdir(filepath.Dir(path), 0o700); err != nil {
				t.Fatal(err)
			}
			db, err := Open(path, url.Values{"mode": {"rwc"}})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if _, err := db.Exec(`CREATE TABLE a (x);`); err != nil {
				t.Fatal(err)
			}
			if info, err := os.Stat(path); err != nil || info.Size() == 0 {
				t.Errorf("the database is not at its path: %v", err)
			}
			if entries, err := os.ReadDir(parent); err != nil || len(entries) != 1 {
				t.Errorf("files beside the folder: %v, %v", entries, err)
			}
		})
	}
}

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
