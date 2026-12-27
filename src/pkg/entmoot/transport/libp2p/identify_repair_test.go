package libp2ptransport

import (
	"context"
	"encoding/binary"
	"sync"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/p2p/protocol/identify"
)

// Identify runs once per connection, and pubsub ignores a peer until it
// succeeds. When it fails, as on a busy machine, the nodes must still get each
// other's live messages.
func TestFailedIdentifyIsRepaired(t *testing.T) {
	interval, grace, late := resyncInterval, identifyGrace, lateSubscriptionGrace
	resyncInterval, identifyGrace = 300*time.Millisecond, time.Second
	// The one check after adding a group is over before the nodes connect: it
	// would repair the link from the remote side.
	lateSubscriptionGrace = 0
	defer func() { resyncInterval, identifyGrace, lateSubscriptionGrace = interval, grace, late }()
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	pair := mustLivePair(t, ctx, "/ip4/127.0.0.1/udp/0/webrtc-direct")
	local, remote := pair.hosts[0], pair.hosts[1]
	_ = local.Network().ClosePeer(remote.ID())
	// What a node noted on the old connection would repair the new one, too.
	waitUntil(t, "the nodes are apart and have forgotten each other's announcements", func() bool {
		return len(local.Network().ConnsToPeer(remote.ID())) == 0 && len(remote.Network().ConnsToPeer(local.ID())) == 0 &&
			len(pair.routers[0].filter.announced.snapshot()) == 0 && len(pair.routers[1].filter.announced.snapshot()) == 0
	})

	// The remote node fails Identify on the first connection and answers on
	// later ones. A second Identify service would not do: it pushes its
	// protocols on the first connection too, which repairs that one.
	var (
		mu    sync.Mutex
		first network.Conn
	)
	failed := make(chan struct{})
	remote.SetStreamHandler(identify.ID, func(s network.Stream) {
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
		for _, id := range remote.Mux().Protocols() {
			message = append(message, 3<<3|2) // Identify.protocols
			message = binary.AppendUvarint(message, uint64(len(id)))
			message = append(message, id...)
		}
		_, _ = s.Write(append(binary.AppendUvarint(nil, uint64(len(message))), message...))
		_ = s.Close()
	})
	if err := remote.Connect(ctx, peer.AddrInfo{ID: local.ID(), Addrs: local.Addrs()}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-failed:
	case <-ctx.Done():
		t.Fatal("the node never asked the other to identify itself")
	}

	local.Peerstore().AddAddrs(remote.ID(), remote.Addrs(), time.Hour)
	waitUntil(t, "both nodes hold each other's subscription again", pair.subscribed)
	pair.mustDeliverBothWays(t, ctx)
}
