package libp2ptransport

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	libp2p "github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"

	"entmoot/pkg/entmoot/keystore"
	"entmoot/pkg/entmoot/membership"
	"entmoot/pkg/entmoot/store/storetest"
)

// setLateSubscriptionGrace sets, for one test, how long after adding a group
// the router reconnects to native members that are not subscribed.
func setLateSubscriptionGrace(t *testing.T, d time.Duration) {
	t.Helper()
	grace := lateSubscriptionGrace
	lateSubscriptionGrace = d
	t.Cleanup(func() { lateSubscriptionGrace = grace })
}

// Two nodes whose routers are connected before either adds the group: the
// first to add it announces SUBSCRIBE to a peer that does not have the topic
// yet. Each must end up holding the other's subscription. Both restart the
// session, and when they do so at once a subscription can be lost again; the
// timer then restarts it once more, a minute later outside this test.
func TestGroupAddedAfterPeersConnectSeesEachSubscription(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	setLateSubscriptionGrace(t, 200*time.Millisecond)
	interval := resyncInterval
	resyncInterval = 100 * time.Millisecond
	defer func() { resyncInterval = interval }()
	identities := []*keystore.Identity{mustIdentity(t), mustIdentity(t)}
	hosts := make([]host.Host, 2)
	routers := make([]*LiveRouter, 2)
	for i := range hosts {
		var err error
		hosts[i], _, err = NewHost(ctx, identities[i], libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
		if err != nil {
			t.Fatal(err)
		}
		defer hosts[i].Close()
		if routers[i], err = NewLiveRouter(ctx, hosts[i], nil); err != nil {
			t.Fatal(err)
		}
		defer routers[i].Close()
		routers[i].filter.announced.restartWait = time.Second
	}
	if err := hosts[1].Connect(ctx, peer.AddrInfo{ID: hosts[0].ID(), Addrs: hosts[0].Addrs()}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond) // both pubsub streams up, no topic yet
	groupID, group := mustOpenGroup(t, identities[0], identities[1])
	for i, router := range routers {
		if _, err := router.AddGroup(ctx, LiveConfig{Host: hosts[i], GroupID: groupID, Group: group, Store: storetest.New(t)}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(300 * time.Millisecond) // router 0's announce reaches router 1 before router 1 has the topic
	}
	deadline := time.Now().Add(20 * time.Second)
	for {
		a, b := routers[0].TopicStats()[groupID].Subscribers, routers[1].TopicStats()[groupID].Subscribers
		if a == 1 && b == 1 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("subscribers held: node 0 %d, node 1 %d; want 1 and 1", a, b)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// A native peer subscribed to the group topic before this node knew it as a
// member: its SUBSCRIBE was refused. Once its membership arrives, the node
// restarts the session and holds the subscription; a peer that never becomes
// a member keeps its connection and stays refused.
func TestRefusedSubscriptionIsAcceptedOnceThePeerIsAMember(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	interval := resyncInterval
	resyncInterval = 100 * time.Millisecond
	defer func() { resyncInterval = interval }()
	setLateSubscriptionGrace(t, 0) // the check after adding the group runs before any peer connects
	founder, joiner, outsider := mustIdentity(t), mustIdentity(t), mustIdentity(t)
	node, _, err := NewHost(ctx, founder, libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	router, err := NewLiveRouter(ctx, node, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer router.Close()
	groupID, group := mustOpenGroup(t, founder)
	if _, err := router.AddGroup(ctx, LiveConfig{Host: node, GroupID: groupID, Group: group, Store: storetest.New(t)}); err != nil {
		t.Fatal(err)
	}
	disconnects := map[peer.ID]int{}
	var mu sync.Mutex
	node.Network().Notify(&network.NotifyBundle{DisconnectedF: func(_ network.Network, c network.Conn) {
		mu.Lock()
		disconnects[c.RemotePeer()]++
		mu.Unlock()
	}})
	// plain GossipSub peers subscribed to the group's topic
	peers := map[*keystore.Identity]host.Host{}
	for _, identity := range []*keystore.Identity{joiner, outsider} {
		h, _, err := NewHost(ctx, identity, libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
		if err != nil {
			t.Fatal(err)
		}
		defer h.Close()
		ps, err := pubsub.NewGossipSub(ctx, h)
		if err != nil {
			t.Fatal(err)
		}
		topic, err := ps.Join(GroupTopic(groupID))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := topic.Subscribe(); err != nil {
			t.Fatal(err)
		}
		if err := h.Connect(ctx, peer.AddrInfo{ID: node.ID(), Addrs: node.Addrs()}); err != nil {
			t.Fatal(err)
		}
		peers[identity] = h
	}
	held := func(h host.Host) bool { return slices.Contains(router.pubsub.ListPeers(GroupTopic(groupID)), h.ID()) }
	time.Sleep(500 * time.Millisecond)
	if held(peers[joiner]) || held(peers[outsider]) {
		t.Fatal("a non-member's subscription was accepted")
	}
	if _, err := group.SignRecord(joiner, membership.Record{Kind: membership.KindJoin}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(8 * time.Second)
	for !held(peers[joiner]) {
		if time.Now().After(deadline) {
			t.Fatal("the new member's subscription is still not held")
		}
		time.Sleep(50 * time.Millisecond)
	}
	time.Sleep(500 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if held(peers[outsider]) || disconnects[peers[outsider].ID()] != 0 {
		t.Fatalf("outsider: held=%v disconnects=%d; want refused and left connected", held(peers[outsider]), disconnects[peers[outsider].ID()])
	}
	if node.Network().Connectedness(peers[joiner].ID()) != network.Connected {
		t.Fatal("the new member is not connected after the restart")
	}
}

// A member announcing many groups this node does not have, and this one,
// before the node adds it: its subscription is held once the node does,
// however many other topics came with it.
func TestGroupAddedLaterHoldsAMemberThatAnnouncedManyTopics(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	setLateSubscriptionGrace(t, 200*time.Millisecond)
	founder, member := mustIdentity(t), mustIdentity(t)
	node, _, err := NewHost(ctx, founder, libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	router, err := NewLiveRouter(ctx, node, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer router.Close()
	groupID, group := mustOpenGroup(t, founder, member)
	h, _, err := NewHost(ctx, member, libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	ps, err := pubsub.NewGossipSub(ctx, h)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 12; i++ {
		topic, err := ps.Join(GroupTopic(mustGroupID(t)))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := topic.Subscribe(); err != nil {
			t.Fatal(err)
		}
	}
	topic, err := ps.Join(GroupTopic(groupID))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := topic.Subscribe(); err != nil {
		t.Fatal(err)
	}
	if err := h.Connect(ctx, peer.AddrInfo{ID: node.ID(), Addrs: node.Addrs()}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond) // the member's hello, with all 13 topics, was refused
	if _, err := router.AddGroup(ctx, LiveConfig{Host: node, GroupID: groupID, Group: group, Store: storetest.New(t)}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(8 * time.Second)
	for !slices.Contains(router.pubsub.ListPeers(GroupTopic(groupID)), h.ID()) {
		if time.Now().After(deadline) {
			t.Fatal("the member's subscription is not held after the node added the group")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// A peer subscribed before the node added the group, and a member only after
// the check that follows adding it: the timer still picks it up.
func TestPeerRefusedBeforeTheGroupAndAMemberAfterItIsHeld(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	setLateSubscriptionGrace(t, 100*time.Millisecond)
	interval := resyncInterval
	resyncInterval = 100 * time.Millisecond
	defer func() { resyncInterval = interval }()
	founder, joiner := mustIdentity(t), mustIdentity(t)
	node, _, err := NewHost(ctx, founder, libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	router, err := NewLiveRouter(ctx, node, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer router.Close()
	groupID, group := mustOpenGroup(t, founder)
	h, _, err := NewHost(ctx, joiner, libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	ps, err := pubsub.NewGossipSub(ctx, h)
	if err != nil {
		t.Fatal(err)
	}
	topic, err := ps.Join(GroupTopic(groupID))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := topic.Subscribe(); err != nil {
		t.Fatal(err)
	}
	if err := h.Connect(ctx, peer.AddrInfo{ID: node.ID(), Addrs: node.Addrs()}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond) // refused: the node has no such group yet
	if _, err := router.AddGroup(ctx, LiveConfig{Host: node, GroupID: groupID, Group: group, Store: storetest.New(t)}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond) // past the check after adding the group
	if _, err := group.SignRecord(joiner, membership.Record{Kind: membership.KindJoin}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(6 * time.Second)
	for !slices.Contains(router.pubsub.ListPeers(GroupTopic(groupID)), h.ID()) {
		if time.Now().After(deadline) {
			t.Fatal("the late member's subscription is not held")
		}
		time.Sleep(50 * time.Millisecond)
	}
}
