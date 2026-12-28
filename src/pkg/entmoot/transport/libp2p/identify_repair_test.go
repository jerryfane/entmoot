package libp2ptransport

import (
	"context"
	"encoding/binary"
	"slices"
	"sync"
	"testing"
	"time"

	libp2p "github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/p2p/protocol/identify"

	"entmoot/pkg/entmoot/store/storetest"
)

// Identify runs once per connection, and pubsub ignores a peer until it
// succeeds. When it fails, as on a busy machine, the nodes must still get each
// other's live messages.
func TestFailedIdentifyIsRepaired(t *testing.T) {
	t.Run("on one side", func(t *testing.T) { testFailedIdentifyIsRepaired(t, false) })
	t.Run("on both sides", func(t *testing.T) { testFailedIdentifyIsRepaired(t, true) })
}

func testFailedIdentifyIsRepaired(t *testing.T, bothSides bool) {
	interval, grace, late := resyncInterval, identifyGrace, lateSubscriptionGrace
	resyncInterval, identifyGrace = 300*time.Millisecond, time.Second
	// The one check after adding a group is over before the nodes connect: it
	// would repair the link from the remote side.
	lateSubscriptionGrace = 0
	defer func() { resyncInterval, identifyGrace, lateSubscriptionGrace = interval, grace, late }()
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	pair := mustUnconnectedPair(t, ctx, "/ip4/127.0.0.1/udp/0/webrtc-direct")
	local, remote := pair.hosts[0], pair.hosts[1]

	failures := []<-chan struct{}{failFirstIdentify(remote)}
	if bothSides {
		failures = append(failures, failFirstIdentify(local))
	}
	if err := remote.Connect(ctx, peer.AddrInfo{ID: local.ID(), Addrs: local.Addrs()}); err != nil {
		t.Fatal(err)
	}
	for _, failed := range failures {
		select {
		case <-failed:
		case <-ctx.Done():
			t.Fatal("a node never asked the other to identify itself")
		}
	}

	local.Peerstore().AddAddrs(remote.ID(), remote.Addrs(), time.Hour)
	waitUntil(t, "both nodes hold each other's subscription", pair.subscribed)
	pair.mustDeliverBothWays(t, ctx)
}

// A node that dials in while the other is still starting announces its groups
// before the other has them. When the other cannot identify it either, only the
// node that dialled can tell that something is wrong.
func TestFailedIdentifyBeforeTheGroupIsRepaired(t *testing.T) {
	interval, grace := resyncInterval, identifyGrace
	resyncInterval, identifyGrace = 300*time.Millisecond, 2*time.Second
	defer func() { resyncInterval, identifyGrace = interval, grace }()
	setLateSubscriptionGrace(t, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	pair := mustUnconnectedPair(t, ctx, "/ip4/127.0.0.1/udp/0/webrtc-direct")
	starting, dialler := pair.hosts[0], pair.hosts[1]
	if err := pair.lives[0].Close(); err != nil {
		t.Fatal(err)
	}
	failFirstIdentify(dialler)
	if err := dialler.Connect(ctx, peer.AddrInfo{ID: starting.ID(), Addrs: starting.Addrs()}); err != nil {
		t.Fatal(err)
	}
	first := dialler.Network().ConnsToPeer(starting.ID())[0]
	waitUntil(t, "the dialler announces its groups", func() bool {
		return slices.ContainsFunc(starting.Network().ConnsToPeer(dialler.ID()), hasPubsubReader)
	})
	time.Sleep(300 * time.Millisecond)
	live, err := pair.routers[0].AddGroup(ctx, LiveConfig{Host: starting, GroupID: pair.groupID, Group: pair.group, Store: storetest.New(t)})
	if err != nil {
		t.Fatal(err)
	}
	pair.lives[0] = live
	if first.IsClosed() {
		t.Fatal("the connection was replaced before the group was added")
	}
	waitUntil(t, "both nodes hold each other's subscription", pair.subscribed)
	pair.mustDeliverBothWays(t, ctx)
}

// Restarts that do not help come ever more rarely; after one that helped, the
// next may come after the usual wait again.
func TestSessionRestartsBackOff(t *testing.T) {
	subs, p, now := newAnnouncedSubs(), peer.ID("peer"), time.Now()
	restart := func(after time.Duration, want bool) {
		t.Helper()
		now = now.Add(after)
		if got := subs.claimRestart(p, now); got != want {
			t.Fatalf("restart allowed = %v, want %v", got, want)
		}
	}
	restart(0, true)
	for _, wait := range []time.Duration{1, 2, 4, 8, 10, 10} {
		restart(wait*time.Minute-time.Second, false)
		restart(time.Second, true)
	}
	restart(20*time.Minute, true)
	restart(time.Minute, true)
}

// A session seen working needs no longer wait before its next restart, such as
// for the next group this node adds.
func TestRestartWaitEndsOnceTheSessionWorks(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pair := mustLivePair(t, ctx, "/ip4/127.0.0.1/tcp/0")
	waitUntil(t, "both nodes hold each other's subscription", pair.subscribed)
	router, p := pair.routers[0], pair.hosts[1].ID()
	setLastRestart(router, p, 90*time.Second, 10*time.Minute)
	router.resyncAnnounced(ctx, 0)
	if !router.filter.announced.claimRestart(p, time.Now()) {
		t.Fatal("a working session still has to wait")
	}
}

// A group added right after a restart gets no restart of its own at once. The
// subscription its member announced earlier must not stay lost.
func TestGroupAddedRightAfterARestartIsRepaired(t *testing.T) {
	interval := resyncInterval
	resyncInterval = 200 * time.Millisecond
	defer func() { resyncInterval = interval }()
	setLateSubscriptionGrace(t, 200*time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	pair := mustUnconnectedPair(t, ctx, "/ip4/127.0.0.1/tcp/0")
	local, remote := pair.hosts[0], pair.hosts[1]
	if err := pair.lives[0].Close(); err != nil {
		t.Fatal(err)
	}
	if err := remote.Connect(ctx, peer.AddrInfo{ID: local.ID(), Addrs: local.Addrs()}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the remote node announces its groups", func() bool {
		return slices.ContainsFunc(local.Network().ConnsToPeer(remote.ID()), hasPubsubReader)
	})
	time.Sleep(300 * time.Millisecond)
	local.Peerstore().AddAddrs(remote.ID(), remote.Addrs(), time.Hour)
	setLastRestart(pair.routers[0], remote.ID(), sessionRestartInterval-2*time.Second, sessionRestartInterval)
	live, err := pair.routers[0].AddGroup(ctx, LiveConfig{Host: local, GroupID: pair.groupID, Group: pair.group, Store: storetest.New(t)})
	if err != nil {
		t.Fatal(err)
	}
	pair.lives[0] = live
	waitUntil(t, "both nodes hold each other's subscription", pair.subscribed)
	pair.mustDeliverBothWays(t, ctx)
}

// A member that connected after a group was added has announced all it runs, so
// a group it does not run must not cost it its connection.
func TestMemberWithoutTheGroupKeepsItsNewConnection(t *testing.T) {
	setLateSubscriptionGrace(t, 500*time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pair := mustUnconnectedPair(t, ctx, "/ip4/127.0.0.1/tcp/0")
	local, remote, router := pair.hosts[0], pair.hosts[1], pair.routers[0]
	groupID, group := mustOpenGroup(t, pair.identities[0], pair.identities[1])
	if _, err := router.AddGroup(ctx, LiveConfig{Host: local, GroupID: groupID, Group: group, Store: storetest.New(t)}); err != nil {
		t.Fatal(err)
	}
	added := time.Now()
	if err := remote.Connect(ctx, peer.AddrInfo{ID: local.ID(), Addrs: local.Addrs()}); err != nil {
		t.Fatal(err)
	}
	conn := remote.Network().ConnsToPeer(local.ID())[0]
	waitUntil(t, "both nodes hold each other's subscription", pair.subscribed)
	time.Sleep(time.Second) // the check after adding the group
	if conn.IsClosed() {
		t.Fatal("the check after adding the group closed the connection")
	}
	// A note made just before the member connected again.
	router.filter.announced.note(remote.ID(), GroupTopic(groupID), announcedSub{missing: true, guessed: added})
	router.resyncAnnounced(ctx, 0)
	time.Sleep(500 * time.Millisecond)
	if conn.IsClosed() {
		t.Fatal("the note closed the connection")
	}
}

// The timer decides from a snapshot. An announcement that arrives meanwhile
// must survive the removal of the guess it replaced.
func TestForgettingAGuessKeepsAnAnnouncement(t *testing.T) {
	subs, p, at := newAnnouncedSubs(), peer.ID("node"), time.Now()
	subs.note(p, "topic", announcedSub{missing: true, guessed: at})
	subs.note(p, "topic", announcedSub{missing: true})
	subs.forgetGuess(p, "topic", at)
	if _, noted := subs.snapshot()[p]["topic"]; !noted {
		t.Fatal("the announcement was forgotten")
	}
	subs.note(p, "guess", announcedSub{missing: true, guessed: at})
	subs.forgetGuess(p, "guess", at)
	if _, noted := subs.snapshot()[p]["guess"]; noted {
		t.Fatal("the guess was kept")
	}
}

// setLastRestart makes r believe that it restarted the session with p ago
// before now, and that the next restart has to wait for wait after that.
func setLastRestart(r *LiveRouter, p peer.ID, ago, wait time.Duration) {
	r.filter.announced.mu.Lock()
	defer r.filter.announced.mu.Unlock()
	r.filter.announced.restarted[p] = sessionRestart{at: time.Now().Add(-ago), wait: wait}
}

// failFirstIdentify makes h fail Identify on its first connection and answer on
// later ones; the channel closes at the failure. A second Identify service
// would not do: it pushes its protocols on the first connection too, which
// repairs that one.
func failFirstIdentify(h host.Host) <-chan struct{} {
	var (
		mu    sync.Mutex
		first network.Conn
	)
	failed := make(chan struct{})
	h.SetStreamHandler(identify.ID, func(s network.Stream) {
		mu.Lock()
		if first == nil {
			first = s.Conn()
			close(failed)
		}
		fail := s.Conn() == first
		mu.Unlock()
		if fail {
			_ = s.Reset()
			return
		}
		var message []byte
		for _, id := range h.Mux().Protocols() {
			message = append(message, 3<<3|2) // Identify.protocols
			message = binary.AppendUvarint(message, uint64(len(id)))
			message = append(message, id...)
		}
		_, _ = s.Write(append(binary.AppendUvarint(nil, uint64(len(message))), message...))
		_ = s.Close()
	})
	return failed
}

// A browser that follows a group over a feed never subscribes to it. The node
// must not take that for a lost subscription, even when it could not identify
// the browser and got the group only after the browser connected.
func TestUnidentifiedFeedBrowserKeepsItsConnection(t *testing.T) {
	interval, grace := resyncInterval, identifyGrace
	resyncInterval, identifyGrace = 100*time.Millisecond, 500*time.Millisecond
	defer func() { resyncInterval, identifyGrace = interval, grace }()
	setLateSubscriptionGrace(t, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	nodeIdentity, browserIdentity := mustIdentity(t), mustIdentity(t)
	node, _, err := NewConfiguredHost(ctx, nodeIdentity, HostConfig{ListenAddrs: []string{"/ip4/127.0.0.1/udp/0/webrtc-direct"}})
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	router, err := NewLiveRouter(ctx, node, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer router.Close()
	browser, _, err := NewHost(ctx, browserIdentity, libp2p.NoListenAddrs)
	if err != nil {
		t.Fatal(err)
	}
	defer browser.Close()
	failed := failFirstIdentify(browser)
	if err := browser.Connect(ctx, peer.AddrInfo{ID: node.ID(), Addrs: node.Addrs()}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-failed:
	case <-ctx.Done():
		t.Fatal("the node never asked the browser to identify itself")
	}
	conn := browser.Network().ConnsToPeer(node.ID())[0]
	groupID, group := mustOpenGroup(t, nodeIdentity, browserIdentity)
	if _, err := router.AddGroup(ctx, LiveConfig{Host: node, GroupID: groupID, Group: group, Store: storetest.New(t)}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the node noted the browser for the new group", func() bool {
		return len(router.filter.announced.snapshot()[browser.ID()]) == 1
	})
	time.Sleep(1500 * time.Millisecond)
	if conn.IsClosed() {
		t.Fatal("the node closed the browser's connection")
	}
}
