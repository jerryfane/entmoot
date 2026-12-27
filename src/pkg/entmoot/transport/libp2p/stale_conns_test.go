package libp2ptransport

import (
	"context"
	"io"
	"slices"
	"testing"
	"time"

	libp2p "github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"

	"entmoot/pkg/entmoot/store"
	"entmoot/pkg/entmoot/store/storetest"
)

// A browser page that reloads dials back with the same key while the node
// still holds the old page's webrtc-direct connection. The new page must get
// live messages without waiting for the old connection to time out (live
// node, 2026-11-17: ~35 s, after which the page's subscription was gone and it
// got no live messages for the rest of its session).
func TestReloadedWebRTCPageReceivesLiveMessages(t *testing.T) {
	setLateSubscriptionGrace(t, time.Hour) // its reconnect must not hide a reload that fails
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	nodeIdentity, pageIdentity := mustIdentity(t), mustIdentity(t)
	groupID, group := mustOpenGroup(t, nodeIdentity, pageIdentity)

	node, _, err := NewConfiguredHost(ctx, nodeIdentity, HostConfig{ListenAddrs: []string{"/ip4/127.0.0.1/udp/0/webrtc-direct"}})
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	var dial []ma.Multiaddr
	for _, addr := range node.Network().ListenAddresses() {
		if _, err := addr.ValueForProtocol(ma.P_WEBRTC_DIRECT); err == nil {
			dial = append(dial, addr)
		}
	}
	nodeGroup, err := NewLiveGroup(ctx, LiveConfig{Host: node, GroupID: groupID, Group: group, Store: storetest.New(t)})
	if err != nil {
		t.Fatal(err)
	}
	defer nodeGroup.Close()

	openPage := func() (host.Host, store.MessageStore) {
		page, _, err := NewHost(ctx, pageIdentity, libp2p.NoListenAddrs)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = page.Close() })
		if err := page.Connect(ctx, peer.AddrInfo{ID: node.ID(), Addrs: dial}); err != nil {
			t.Fatal(err)
		}
		messages := storetest.New(t)
		live, err := NewLiveGroup(ctx, LiveConfig{Host: page, GroupID: groupID, Group: group, Store: messages})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = live.Close() })
		time.Sleep(1500 * time.Millisecond) // subscription and mesh setup
		return page, messages
	}

	firstHost, firstPage := openPage()
	waitForMesh(t, nodeGroup, 1)
	before := signedLiveMessage(t, nodeIdentity, group, groupID, 10_000, "before reload")
	if _, err := nodeGroup.Publish(ctx, before); err != nil {
		t.Fatal(err)
	}
	waitForStoredMessage(t, ctx, firstPage, groupID, before.ID)

	// The page reloads: a new connection under the same peer ID while the
	// old one stays open, as a crashed tab's does until WebRTC times it out.
	// A closed page does not dial again, as GossipSub in this one would.
	firstHost.Peerstore().ClearAddrs(node.ID())
	_, secondPage := openPage()
	// Without the repair no message ever arrives. With it, one published before
	// the page's subscription may still be missed on a busy machine.
	for i := range 20 {
		after := signedLiveMessage(t, nodeIdentity, group, groupID, int64(11_000+i), "after reload")
		if _, err := nodeGroup.Publish(ctx, after); err != nil {
			t.Fatal(err)
		}
		time.Sleep(500 * time.Millisecond)
		if has, err := secondPage.Has(ctx, groupID, after.ID); err != nil {
			t.Fatal(err)
		} else if has {
			return
		}
	}
	t.Fatal("the reloaded page received no live message in 10 seconds")
}

// On a busy node the new page has subscribed before GossipSub learns that the
// old connection is gone. The old page here only reads what the node sends, as
// a dead one's buffers do: a second live GossipSub under the same key would
// fight the new one over the node's streams.
func TestReloadedPageKeepsASubscriptionThatOvertakesTheOldConnection(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	nodeIdentity, pageIdentity := mustIdentity(t), mustIdentity(t)
	groupID, group := mustOpenGroup(t, nodeIdentity, pageIdentity)
	node, _, err := NewConfiguredHost(ctx, nodeIdentity, HostConfig{ListenAddrs: []string{"/ip4/127.0.0.1/udp/0/webrtc-direct"}})
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	nodeGroup, err := NewLiveGroup(ctx, LiveConfig{Host: node, GroupID: groupID, Group: group, Store: storetest.New(t)})
	if err != nil {
		t.Fatal(err)
	}
	defer nodeGroup.Close()
	nodeGroup.router.staleConns.closeConn = func(conn network.Conn) error {
		time.Sleep(time.Second)
		return conn.Close()
	}
	// The hold must end because the state is cleared, not because it timed out.
	nodeGroup.router.staleConns.clearTimeout = time.Minute
	remote := peer.AddrInfo{ID: node.ID(), Addrs: node.Addrs()}

	oldPage, _, err := NewHost(ctx, pageIdentity, libp2p.NoListenAddrs)
	if err != nil {
		t.Fatal(err)
	}
	defer oldPage.Close()
	oldPage.SetStreamHandler(pubsub.GossipSubID_v12, func(s network.Stream) { _, _ = io.Copy(io.Discard, s) })
	if err := oldPage.Connect(ctx, remote); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the node writes to the old page", func() bool {
		return slices.ContainsFunc(node.Network().ConnsToPeer(oldPage.ID()), hasPubsubWriter)
	})

	newPage, _, err := NewHost(ctx, pageIdentity, libp2p.NoListenAddrs)
	if err != nil {
		t.Fatal(err)
	}
	defer newPage.Close()
	newGroup, err := NewLiveGroup(ctx, LiveConfig{Host: newPage, GroupID: groupID, Group: group, Store: storetest.New(t)})
	if err != nil {
		t.Fatal(err)
	}
	defer newGroup.Close()
	if err := newPage.Connect(ctx, remote); err != nil {
		t.Fatal(err)
	}
	// past the old connection's end, and GossipSub's retry after it
	time.Sleep(3 * time.Second)
	if got := nodeGroup.router.TopicStats()[groupID].Subscribers; got != 1 {
		t.Fatalf("the node holds %d subscriptions of the reloaded page, want 1", got)
	}
}
