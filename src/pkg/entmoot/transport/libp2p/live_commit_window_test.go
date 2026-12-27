package libp2ptransport

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	libp2p "github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/keystore"
	"entmoot/pkg/entmoot/store"
	"entmoot/pkg/entmoot/store/storetest"
)

// stalledStore holds every Put until release is closed, as a store stuck
// behind a slow disk or another process's lock would.
type stalledStore struct {
	store.MessageStore
	release chan struct{}
	puts    atomic.Int32
}

func (s *stalledStore) Put(ctx context.Context, groupID entmoot.GroupID, message entmoot.Message) (bool, error) {
	s.puts.Add(1)
	<-s.release
	return s.MessageStore.Put(ctx, groupID, message)
}

// Under a commit window a relay accepts and forwards a message without
// waiting for its own store, stores it when the window ends, and reports it
// to OnIngest once committed. A relay whose store stalls therefore no longer
// stalls the members behind it.
func TestLiveCommitWindowRelaysWithoutWaitingForTheStore(t *testing.T) {
	setLateSubscriptionGrace(t, time.Hour) // the test waits for the subscriptions itself
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	identities := []*keystore.Identity{mustIdentity(t), mustIdentity(t), mustIdentity(t)}
	hosts := make([]host.Host, 3)
	for i := range hosts {
		var err error
		hosts[i], _, err = NewHost(ctx, identities[i], libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
		if err != nil {
			t.Fatal(err)
		}
		defer hosts[i].Close()
	}
	groupID, group := mustOpenGroup(t, identities[0], identities[1], identities[2])
	relayStore := &stalledStore{MessageStore: storetest.New(t), release: make(chan struct{})}
	stores := []store.MessageStore{storetest.New(t), relayStore, storetest.New(t)}
	var relayIngests atomic.Int32
	groups := make([]*LiveGroup, 3)
	for i := range groups {
		cfg := LiveConfig{Host: hosts[i], GroupID: groupID, Group: group, Store: stores[i]}
		if i == 1 {
			cfg.CommitWindow = 200 * time.Millisecond
			cfg.OnIngest = func(entmoot.Message) { relayIngests.Add(1) }
		}
		var err error
		groups[i], err = NewLiveGroup(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer groups[i].Close()
	}
	// A line: the publisher and the far member reach each other only
	// through the relay.
	for _, i := range []int{0, 2} {
		if err := hosts[i].Connect(ctx, peer.AddrInfo{ID: hosts[1].ID(), Addrs: hosts[1].Addrs()}); err != nil {
			t.Fatal(err)
		}
	}
	waitForMesh(t, groups[0], 1)
	waitForMesh(t, groups[1], 2)

	const count = 5
	messages := make([]entmoot.Message, count)
	for i := range messages {
		messages[i] = signedLiveMessage(t, identities[0], group, groupID, int64(10_000+i), "move")
		if _, err := groups[0].Publish(ctx, messages[i]); err != nil {
			t.Fatal(err)
		}
	}
	for _, message := range messages {
		waitForStoredMessage(t, ctx, stores[2], groupID, message.ID)
	}
	if n := relayIngests.Load(); n != 0 {
		t.Fatalf("relay reported %d messages its store has not committed", n)
	}

	close(relayStore.release)
	for _, message := range messages {
		waitForStoredMessage(t, ctx, relayStore.MessageStore, groupID, message.ID)
	}
	deadline := time.Now().Add(5 * time.Second)
	for relayIngests.Load() != count && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond)
	if n := relayIngests.Load(); n != count {
		t.Fatalf("relay reported %d messages to OnIngest, want %d", n, count)
	}
}

// Closing a group stores what its current window accepted, so a shutdown
// does not drop messages this node already relayed.
func TestLiveCommitWindowStoresTheLastWindowOnClose(t *testing.T) {
	setLateSubscriptionGrace(t, time.Hour) // the test waits for the subscriptions itself
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	identities := []*keystore.Identity{mustIdentity(t), mustIdentity(t)}
	hosts := make([]host.Host, 2)
	for i := range hosts {
		var err error
		hosts[i], _, err = NewHost(ctx, identities[i], libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
		if err != nil {
			t.Fatal(err)
		}
		defer hosts[i].Close()
	}
	groupID, group := mustOpenGroup(t, identities[0], identities[1])
	stores := []store.MessageStore{storetest.New(t), storetest.New(t)}
	accepted := make(chan struct{}, 1)
	var authorized atomic.Int32
	publisher, err := NewLiveGroup(ctx, LiveConfig{Host: hosts[0], GroupID: groupID, Group: group, Store: stores[0]})
	if err != nil {
		t.Fatal(err)
	}
	defer publisher.Close()
	receiver, err := NewLiveGroup(ctx, LiveConfig{
		Host: hosts[1], GroupID: groupID, Group: group, Store: stores[1],
		CommitWindow: time.Hour,
		Authorize: func(entmoot.Message) error {
			if authorized.Add(1) == 1 {
				accepted <- struct{}{}
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := hosts[1].Connect(ctx, peer.AddrInfo{ID: hosts[0].ID(), Addrs: hosts[0].Addrs()}); err != nil {
		t.Fatal(err)
	}
	waitForMesh(t, publisher, 1)
	message := signedLiveMessage(t, identities[0], group, groupID, 10_000, "last")
	if _, err := publisher.Publish(ctx, message); err != nil {
		t.Fatal(err)
	}
	select {
	case <-accepted:
	case <-ctx.Done():
		t.Fatal("receiver never validated the message")
	}
	for queued := false; !queued; {
		receiver.deferredMu.Lock()
		queued = len(receiver.deferred) == 1
		receiver.deferredMu.Unlock()
		if !queued {
			select {
			case <-ctx.Done():
				t.Fatal("validator never queued the message")
			case <-time.After(time.Millisecond):
			}
		}
	}
	if has, err := stores[1].Has(ctx, groupID, message.ID); err != nil || has {
		t.Fatalf("stored before its window ended: has=%t err=%v", has, err)
	}
	// The same message handed over out of band while it waits is already
	// held: it must not be authorized, and so charged, a second time.
	if state, err := receiver.StoreForHistory(ctx, message); err != nil || state != DeliveryAlreadyStored {
		t.Fatalf("StoreForHistory of a waiting message = %q, %v; want already stored", state, err)
	}
	if n := authorized.Load(); n != 1 {
		t.Fatalf("message authorized %d times", n)
	}
	if err := receiver.Close(); err != nil {
		t.Fatal(err)
	}
	if has, err := stores[1].Has(ctx, groupID, message.ID); err != nil || !has {
		t.Fatalf("Close dropped an accepted message: has=%t err=%v", has, err)
	}
}

// A store slower than the inbound rate must not grow an unbounded backlog:
// once maxDeferredMessages wait for it, the validator stores before
// accepting again, which throttles pubsub as it does without a window.
func TestLiveCommitWindowBoundsWhatWaitsForTheStore(t *testing.T) {
	stalled := &stalledStore{MessageStore: storetest.New(t), release: make(chan struct{})}
	g := &LiveGroup{cfg: LiveConfig{GroupID: mustGroupID(t), Store: stalled, CommitWindow: time.Hour}}
	deferred := 0
	for i := range maxDeferredMessages + 10 {
		var id entmoot.MessageID
		id[0], id[1] = byte(i), byte(i>>8)
		message := entmoot.Message{ID: id, Timestamp: int64(i)}
		if g.storeLater(message) {
			deferred++
		}
		// A repeat of a waiting message is accepted but not queued again,
		// so repeats cannot grow the backlog past the cap.
		if g.Deferred(id) && !g.storeLater(message) {
			t.Fatal("a message already waiting was refused")
		}
	}
	if deferred != maxDeferredMessages {
		t.Fatalf("deferred %d messages behind a stalled store, want %d", deferred, maxDeferredMessages)
	}
	close(stalled.release)
	g.deferredMu.Lock()
	g.closed = true
	if g.flushTimer != nil {
		g.flushTimer.Stop()
	}
	g.flushLocked()
	g.deferredMu.Unlock()
	g.flushes.Wait()
	if len(g.outstanding) != 0 {
		t.Fatalf("%d deferred messages still counted after their Puts returned", len(g.outstanding))
	}
	if n := stalled.puts.Load(); n != maxDeferredMessages {
		t.Fatalf("%d Puts for %d messages: repeats of a waiting message grew the backlog", n, maxDeferredMessages)
	}
}
