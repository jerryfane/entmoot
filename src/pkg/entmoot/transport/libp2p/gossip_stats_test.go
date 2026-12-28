package libp2ptransport

import (
	"context"
	"reflect"
	"testing"
	"time"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/keystore"
	"entmoot/pkg/entmoot/store"
	"entmoot/pkg/entmoot/store/storetest"

	"github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pubsubpb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
)

func TestGossipStatsCountsDropsAndControlIDs(t *testing.T) {
	var g gossipStats
	publish := func(n int) []*pubsubpb.Message { return make([]*pubsubpb.Message, n) }
	ids := func(n int) []string { return make([]string, n) }
	g.SendRPC(&pubsub.RPC{RPC: pubsubpb.RPC{Publish: publish(2), Control: &pubsubpb.ControlMessage{
		Ihave: []*pubsubpb.ControlIHave{{MessageIDs: ids(3)}, {MessageIDs: ids(1)}},
	}}}, "a")
	g.DropRPC(&pubsub.RPC{RPC: pubsubpb.RPC{Publish: publish(1)}}, "slow")
	g.DropRPC(&pubsub.RPC{RPC: pubsubpb.RPC{Publish: publish(2)}}, "slow")
	g.DropRPC(&pubsub.RPC{RPC: pubsubpb.RPC{}}, "other")
	g.RecvRPC(&pubsub.RPC{RPC: pubsubpb.RPC{Control: &pubsubpb.ControlMessage{
		Iwant: []*pubsubpb.ControlIWant{{MessageIDs: ids(4)}, {MessageIDs: ids(2)}},
	}}})
	g.OnNewOutboundStream("a", "/meshsub/1.1.0")
	g.OnClosedOutboundStream("a")

	got := g.take()
	want := GossipStats{
		RPCsSent: 1, MessagesSent: 2, IHaveSent: 4,
		RPCsDropped: 3, MessagesDropped: 3, DropPeers: 2,
		IWantReceived: 6, WritersOpened: 1, WritersClosed: 1,
	}
	if got != want {
		t.Fatalf("take() = %+v, want %+v", got, want)
	}
	if again := g.take(); !again.IsZero() {
		t.Fatalf("second take() = %+v, want a new empty interval", again)
	}
	g.DropRPC(&pubsub.RPC{}, "slow")
	if got := g.take().DropPeers; got != 1 {
		t.Fatalf("DropPeers after a new interval = %d, want 1 (only this interval's peers)", got)
	}
}

func TestGossipStatsCountsRealGossip(t *testing.T) {
	setLateSubscriptionGrace(t, time.Hour) // the test waits for the subscriptions itself
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	sender, receiver := mustIdentity(t), mustIdentity(t)
	hosts := make([]host.Host, 2)
	for i, identity := range []*keystore.Identity{sender, receiver} {
		var err error
		hosts[i], _, err = NewHost(ctx, identity, libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
		if err != nil {
			t.Fatal(err)
		}
		defer hosts[i].Close()
	}
	groupID, group := mustOpenGroup(t, sender, receiver)
	stores := []store.MessageStore{storetest.New(t), storetest.New(t)}
	routers := make([]*LiveRouter, 2)
	lives := make([]*LiveGroup, 2)
	for i := range hosts {
		defer stores[i].Close()
		var err error
		routers[i], err = NewLiveRouter(ctx, hosts[i], nil)
		if err != nil {
			t.Fatal(err)
		}
		defer routers[i].Close()
		lives[i], err = routers[i].AddGroup(ctx, LiveConfig{Host: hosts[i], GroupID: groupID, Group: group, Store: stores[i]})
		if err != nil {
			t.Fatal(err)
		}
		defer lives[i].Close()
	}
	if err := hosts[1].Connect(ctx, peer.AddrInfo{ID: hosts[0].ID(), Addrs: hosts[0].Addrs()}); err != nil {
		t.Fatal(err)
	}
	waitForMesh(t, lives[0], 1)
	message := signedLiveMessage(t, sender, group, groupID, time.Now().UnixMilli(), "counted")
	if _, err := lives[0].Publish(ctx, message); err != nil {
		t.Fatal(err)
	}
	waitForStoredMessage(t, ctx, stores[1], groupID, message.ID)

	if got, want := routers[0].TopicStats(), map[entmoot.GroupID]TopicStats{groupID: {Subscribers: 1, ConnectedMembers: 1}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("TopicStats() = %+v, want %+v", got, want)
	}
	sent := routers[0].TakeGossipStats()
	if sent.MessagesSent < 1 || sent.WritersOpened < 1 || sent.RPCsDropped != 0 {
		t.Fatalf("sender stats = %+v, want the message sent on an opened writer and nothing dropped", sent)
	}
	// The validator stores the message before pubsub traces its delivery, so
	// the count can trail the store by a moment.
	var delivered, rejected uint64
	for delivered == 0 && ctx.Err() == nil {
		got := routers[1].TakeGossipStats()
		delivered, rejected = delivered+got.Delivered, rejected+got.Rejected
		time.Sleep(10 * time.Millisecond)
	}
	if delivered != 1 || rejected != 0 {
		t.Fatalf("receiver delivered=%d rejected=%d, want one delivered message", delivered, rejected)
	}
	time.Sleep(200 * time.Millisecond)
	if next := routers[1].TakeGossipStats(); next.Delivered != 0 {
		t.Fatalf("receiver next interval = %+v, want the delivery counted once", next)
	}
}
