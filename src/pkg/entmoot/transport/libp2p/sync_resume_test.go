package libp2ptransport

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/libp2p/go-libp2p/core/peer"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/membership"
	"entmoot/pkg/entmoot/merkle"
	"entmoot/pkg/entmoot/signing"
	"entmoot/pkg/entmoot/store"
	"entmoot/pkg/entmoot/store/storetest"
)

// The observer delegates storage and paging to SQLite. Its only intervention
// closes a real transport connection in the middle of a body response.
type interruptedHistoryStore struct {
	*store.SQLite
	reads        atomic.Uint64
	initialPages atomic.Uint64
	interrupt    func() error
}

// GetEncoded cuts the connection while the server reads the bodies of the
// second page, mid-transfer.
func (s *interruptedHistoryStore) GetEncoded(ctx context.Context, group entmoot.GroupID, ids []entmoot.MessageID) (map[entmoot.MessageID][]byte, error) {
	read := s.reads.Add(uint64(len(ids)))
	if before := read - uint64(len(ids)); before < 97 && read >= 97 {
		if err := s.interrupt(); err != nil {
			return nil, err
		}
	}
	return s.SQLite.GetEncoded(ctx, group, ids)
}

func (s *interruptedHistoryStore) MessageIDsPage(ctx context.Context, group entmoot.GroupID, since int64, after *store.RangeCursor, generation uint64, limit int) (store.MessageIDPage, error) {
	if after == nil {
		s.initialPages.Add(1)
	}
	return s.SQLite.MessageIDsPage(ctx, group, since, after, generation, limit)
}

// busyHistoryStore stores one queued message whenever a client continues a
// page, the way a keeper in a busy group stores live traffic between pages.
type busyHistoryStore struct {
	*store.SQLite
	group        entmoot.GroupID
	initialPages atomic.Uint64
	mu           sync.Mutex
	queued       []entmoot.Message
	putErr       error
}

func (s *busyHistoryStore) MessageIDsPage(ctx context.Context, group entmoot.GroupID, since int64, after *store.RangeCursor, generation uint64, limit int) (store.MessageIDPage, error) {
	if after == nil {
		s.initialPages.Add(1)
	} else {
		s.mu.Lock()
		if len(s.queued) > 0 {
			if _, err := s.SQLite.Put(ctx, s.group, s.queued[0]); err != nil && s.putErr == nil {
				s.putErr = err
			}
			s.queued = s.queued[1:]
		}
		s.mu.Unlock()
	}
	return s.SQLite.MessageIDsPage(ctx, group, since, after, generation, limit)
}

// Every message a keeper stores bumps its generation. A client that restarted
// from the beginning on each bump never got past the first page of a busy
// group's history (#294). It now reaches the end in one pass, and the pass
// after it picks up what was stored behind its cursor.
func TestHistoryCatchUpFinishesWhileKeeperStoresMessages(t *testing.T) {
	f := newSnapshotLifecycleFixture(t)
	group := f.groups[0]
	for sequence := 5; sequence <= 600; sequence++ {
		f.addMessage(t, group, sequence)
	}
	signer, err := signing.NewLocalSigner(mustNodeInfo(t, f.founder.PublicKey), f.founder)
	if err != nil {
		t.Fatal(err)
	}
	head := f.head(group)
	sign := func(timestamp int64, label string) entmoot.Message {
		message, err := signer.SignMessage(f.ctx, entmoot.Message{
			Version: 2, GroupID: group, Timestamp: timestamp,
			Topics: []string{"sync"}, Content: []byte(label), RosterHead: &head,
		})
		if err != nil {
			t.Fatal(err)
		}
		return message
	}
	// The first message stored mid-pass is dated before all the history, as a
	// late relay would be; the rest are live traffic dated after it.
	behind := sign(9_000, "late")
	queued := []entmoot.Message{behind}
	for sequence := 601; sequence <= 610; sequence++ {
		queued = append(queued, sign(int64(10_000+sequence), fmt.Sprintf("live-%d", sequence)))
	}
	observed := &busyHistoryStore{SQLite: f.store, group: group, queued: queued}
	server := &SyncServer{
		Host: f.serverHost, Store: observed,
		Group: func(id entmoot.GroupID) (*membership.Group, bool) {
			group, ok := f.membership[id]
			return group, ok
		},
	}
	if err := server.Install(); err != nil {
		t.Fatal(err)
	}
	destination := storetest.New(t)
	defer destination.Close()
	state := new(HistorySyncState)
	validate := func(message entmoot.Message, _ *merkle.Proof) error {
		return signing.VerifyMessage(message, message.Author)
	}
	keepers := []peer.AddrInfo{f.remote}

	first := SyncFromKeepers(f.ctx, f.client, group, keepers, destination, validate, state)[0]
	if first.Err != nil || first.BudgetExhausted {
		t.Fatalf("first pass err=%v budget_exhausted=%t", first.Err, first.BudgetExhausted)
	}
	if starts := observed.initialPages.Load(); starts != 1 {
		t.Fatalf("restarted history from the beginning %d times in one pass", starts)
	}
	if first.SnapshotChanges == 0 || first.ConvergedHint {
		t.Fatalf("first pass snapshot_changes=%d converged=%t, want changes and no convergence", first.SnapshotChanges, first.ConvergedHint)
	}
	for _, id := range f.ids[group] {
		if present, err := destination.Has(f.ctx, group, id); err != nil || !present {
			t.Fatalf("first pass missed history %s: %v", id, err)
		}
	}

	// Later passes start from the beginning; the keeper stops storing once
	// its queue is empty, so they converge.
	converged := false
	for pass := 0; pass < 4 && !converged; pass++ {
		item := SyncFromKeepers(f.ctx, f.client, group, keepers, destination, validate, state)[0]
		if item.Err != nil {
			t.Fatal(item.Err)
		}
		converged = item.ConvergedHint
	}
	observed.mu.Lock()
	putErr, left := observed.putErr, len(observed.queued)
	observed.mu.Unlock()
	if putErr != nil {
		t.Fatal(putErr)
	}
	if left != 0 {
		t.Fatalf("%d queued messages were never stored by the keeper", left)
	}
	for _, message := range queued {
		if present, err := destination.Has(f.ctx, group, message.ID); err != nil || !present {
			t.Fatalf("message %q stored while the keeper was listed is missing: %v", message.Content, err)
		}
	}
	if !converged {
		t.Fatal("catch-up never converged once the keeper went quiet")
	}
}

func TestHistoryResumesInterruptedPageWithoutRestartingSnapshot(t *testing.T) {
	f := newSnapshotLifecycleFixture(t)
	group := f.groups[0]
	// The fixture seeds sequences 1-4; carry the group to 600 messages.
	for sequence := 5; sequence <= 600; sequence++ {
		f.addMessage(t, group, sequence)
	}
	observed := &interruptedHistoryStore{SQLite: f.store, interrupt: func() error { return f.client.Network().ClosePeer(f.remote.ID) }}
	// Reuse the real fixture host and authorization, replacing only its store
	// with an observing decorator. No protocol response is fabricated.
	server := &SyncServer{
		Host: f.serverHost, Store: observed,
		Group: func(id entmoot.GroupID) (*membership.Group, bool) {
			group, ok := f.membership[id]
			return group, ok
		},
	}
	if err := server.Install(); err != nil {
		t.Fatal(err)
	}
	destination := storetest.New(t)
	defer destination.Close()
	state := new(HistorySyncState)
	validate := func(message entmoot.Message, _ *merkle.Proof) error {
		return signing.VerifyMessage(message, message.Author)
	}
	keepers := []peer.AddrInfo{f.remote}
	// A connection cut mid-body must cost neither the snapshot nor the history
	// already transferred. How many passes the client needs is its own business.
	inserted := 0
	converged := false
	for pass := 0; pass < 4 && !converged; pass++ {
		item := SyncFromKeepers(f.ctx, f.client, group, keepers, destination, validate, state)[0]
		inserted += item.Inserted
		converged = item.ConvergedHint
	}
	if !converged || inserted != 600 {
		t.Fatalf("interrupted history converged=%t inserted=%d, want 600", converged, inserted)
	}
	for _, id := range f.ids[group] {
		if present, err := destination.Has(f.ctx, group, id); err != nil || !present {
			t.Fatalf("missing signed history %s: %v", id, err)
		}
	}
	if starts := observed.initialPages.Load(); starts != 1 {
		t.Fatalf("restarted history from the beginning %d times", starts)
	}
}

type alwaysChangedStore struct {
	*store.SQLite
	pages atomic.Uint64
}

func (s *alwaysChangedStore) MessageIDsPage(ctx context.Context, group entmoot.GroupID, since int64, after *store.RangeCursor, generation uint64, limit int) (store.MessageIDPage, error) {
	s.pages.Add(1)
	page, err := s.SQLite.MessageIDsPage(ctx, group, since, after, generation, limit)
	page.SnapshotChanged = true
	return page, err
}

// An honest keeper serves a page within a fresh-token and a fresh-generation
// retry. One that answers snapshot_expired to everything is reported as
// failing after those, not retried to the page cap and reported available
// (#296).
func TestHistoryCatchUpGivesUpOnAKeeperThatAlwaysExpires(t *testing.T) {
	f := newSnapshotLifecycleFixture(t)
	group := f.groups[0]
	faulty := &alwaysChangedStore{SQLite: f.store}
	server := &SyncServer{
		Host: f.serverHost, Store: faulty,
		Group: func(id entmoot.GroupID) (*membership.Group, bool) {
			group, ok := f.membership[id]
			return group, ok
		},
	}
	if err := server.Install(); err != nil {
		t.Fatal(err)
	}
	destination := storetest.New(t)
	defer destination.Close()
	validate := func(message entmoot.Message, _ *merkle.Proof) error {
		return signing.VerifyMessage(message, message.Author)
	}
	item := SyncFromKeepers(f.ctx, f.client, group, []peer.AddrInfo{f.remote}, destination, validate, new(HistorySyncState))[0]
	if item.Err == nil {
		t.Fatalf("a keeper that always expires was reported fine: %+v", item)
	}
	if pages := faulty.pages.Load(); pages > 3 {
		t.Fatalf("asked a keeper that always expires for %d pages", pages)
	}
}
