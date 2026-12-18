package store

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"entmoot/pkg/entmoot"
)

// Puts that arrive while a transaction holds the group's connection share
// the next one, and each caller still gets its own outcome: inserted once,
// a duplicate reported as such, a pruned message refused, a cancelled caller
// told so without its message being stored.
func TestSQLiteConcurrentPutsShareATransaction(t *testing.T) {
	ctx := context.Background()
	s, err := OpenSQLite(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	gid := randGroupID(t)

	pruned := mkMsg(t, gid, testAuthor(1, 1), 10, "pruned")
	if _, err := s.Put(ctx, gid, pruned); err != nil {
		t.Fatal(err)
	}
	if n, err := s.PruneBefore(ctx, gid, 20); err != nil || n != 1 {
		t.Fatalf("PruneBefore = %d, %v", n, err)
	}
	held := mkMsg(t, gid, testAuthor(2, 2), 30, "held")
	if _, err := s.Put(ctx, gid, held); err != nil {
		t.Fatal(err)
	}
	before := s.WriteStats()[gid]

	const fresh = 40
	messages := make([]entmoot.Message, fresh)
	for i := range messages {
		messages[i] = mkMsg(t, gid, testAuthor(uint32(i%4)+3, byte(i)), int64(100+i), "m")
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	late := mkMsg(t, gid, testAuthor(9, 9), 500, "late")

	// Hold the group's only connection so every Put below queues.
	db, err := s.dbFor(gid)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}

	type outcome struct {
		inserted bool
		err      error
	}
	var wg sync.WaitGroup
	put := func(ctx context.Context, m entmoot.Message, out *outcome) {
		wg.Go(func() { out.inserted, out.err = s.Put(ctx, gid, m) })
	}
	commit := s.committer(gid)
	waitFor := func(what string, done func() bool) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for {
			commit.mu.Lock()
			ok := done()
			commit.mu.Unlock()
			if ok {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting until %s", what)
			}
			time.Sleep(time.Millisecond)
		}
	}
	results := make([]outcome, fresh)
	// The first Put leads: it takes itself off the queue and waits for the
	// connection. Everything after it queues behind.
	put(ctx, messages[0], &results[0])
	waitFor("the first Put leads", func() bool { return commit.busy && len(commit.pending) == 0 })
	var duplicate, again, refused, gone outcome
	for i := 1; i < fresh; i++ {
		put(ctx, messages[i], &results[i])
	}
	put(ctx, messages[0], &duplicate)
	put(ctx, held, &again)
	put(ctx, pruned, &refused)
	put(cancelled, late, &gone)
	waitFor("every other Put queues", func() bool { return len(commit.pending) == fresh+3 })
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	wg.Wait()

	insertedOnce := map[entmoot.MessageID]int{}
	for i, result := range append(results, duplicate) {
		if result.err != nil {
			t.Fatalf("Put %d: %v", i, result.err)
		}
		if result.inserted {
			insertedOnce[messages[i%fresh].ID]++
		}
	}
	for _, m := range messages {
		if insertedOnce[m.ID] != 1 {
			t.Fatalf("message %s reported inserted %d times", m.ID, insertedOnce[m.ID])
		}
		if ok, err := s.Has(ctx, gid, m.ID); err != nil || !ok {
			t.Fatalf("message %s not stored: %v", m.ID, err)
		}
	}
	if again.inserted || again.err != nil {
		t.Fatalf("re-putting a held message = %+v, want (false, nil)", again)
	}
	if refused.inserted || !errors.Is(refused.err, ErrPruned) {
		t.Fatalf("pruned message = %+v, want ErrPruned", refused)
	}
	if gone.inserted || !errors.Is(gone.err, context.Canceled) {
		t.Fatalf("cancelled Put = %+v, want context.Canceled", gone)
	}
	if ok, err := s.Has(ctx, gid, late.ID); err != nil || ok {
		t.Fatalf("cancelled message stored=%t err=%v", ok, err)
	}

	after := s.WriteStats()[gid]
	if got := after.Messages - before.Messages; got != fresh {
		t.Fatalf("stats count %d messages, want %d", got, fresh)
	}
	// The leader's message, then everything that queued behind it.
	if got := after.Transactions - before.Transactions; got != 2 {
		t.Fatalf("%d messages took %d transactions, want 2", fresh, got)
	}
}

// When another process holds the database's write lock past the busy
// timeout, a shared transaction fails for every message in it at once; it
// must not retry each message alone, waiting out the timeout once per
// message (#303).
func TestSQLiteBatchFailsTogetherOnALockHeldElsewhere(t *testing.T) {
	ctx := context.Background()
	s, err := OpenSQLite(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	gid := randGroupID(t)
	if _, err := s.Put(ctx, gid, mkMsg(t, gid, testAuthor(1, 1), 1, "first")); err != nil {
		t.Fatal(err)
	}

	other, err := sql.Open("sqlite", filepath.Join(s.groupsDir, gid.DirName(), "messages.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = other.Close() })
	lock, err := other.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lock.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = lock.ExecContext(ctx, "ROLLBACK"); _ = lock.Close() })

	db, err := s.dbFor(gid)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	const busy = 200 * time.Millisecond
	if _, err := conn.ExecContext(ctx, "PRAGMA busy_timeout = 200"); err != nil {
		t.Fatal(err)
	}

	commit := s.committer(gid)
	waitFor := func(done func() bool) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for {
			commit.mu.Lock()
			ok := done()
			commit.mu.Unlock()
			if ok {
				return
			}
			if time.Now().After(deadline) {
				t.Fatal("timed out waiting for the queue")
			}
			time.Sleep(time.Millisecond)
		}
	}
	const queued = 60
	errs := make([]error, queued+1)
	var wg sync.WaitGroup
	put := func(i int) {
		m := mkMsg(t, gid, testAuthor(uint32(i)+2, byte(i)), int64(10+i), "m")
		wg.Go(func() { _, errs[i] = s.Put(ctx, gid, m) })
	}
	put(0)
	waitFor(func() bool { return commit.busy && len(commit.pending) == 0 })
	for i := 1; i <= queued; i++ {
		put(i)
	}
	waitFor(func() bool { return len(commit.pending) == queued })
	start := time.Now()
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	elapsed := time.Since(start)

	for i, err := range errs {
		if err == nil {
			t.Fatalf("Put %d succeeded while another process held the write lock", i)
		}
	}
	// The leader alone, then one shared attempt: two timeouts. Retrying the
	// batch message by message would take queued+2.
	if elapsed > 15*busy {
		t.Fatalf("Puts failed after %s, more than 15 busy timeouts of %s", elapsed, busy)
	}
}
