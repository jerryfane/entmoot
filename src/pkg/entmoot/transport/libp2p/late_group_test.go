package libp2ptransport

import (
	"context"
	"testing"
	"time"

	libp2p "github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"

	"entmoot/pkg/entmoot/keystore"
	"entmoot/pkg/entmoot/store/storetest"
)

// Two nodes whose routers are connected before either adds the group: the
// first to add it announces SUBSCRIBE to a peer that does not have the topic
// yet. Each must end up holding the other's subscription.
func TestGroupAddedAfterPeersConnectSeesEachSubscription(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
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
		if routers[i], err = NewLiveRouter(ctx, hosts[i]); err != nil {
			t.Fatal(err)
		}
		defer routers[i].Close()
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
	deadline := time.Now().Add(5 * time.Second)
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
