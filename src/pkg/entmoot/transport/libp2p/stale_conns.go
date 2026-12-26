package libp2ptransport

import (
	"slices"
	"sync"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
)

// staleConns is what closeStaleWebRTCConns keeps for one router.
type staleConns struct {
	notifiee network.Notifiee

	mu sync.Mutex
	// clearing holds the peers whose GossipSub stream died with a connection
	// closed here, until GossipSub has cleared what it knew of the peer.
	clearing map[peer.ID]chan struct{}
	// closeConn is network.Conn.Close, slowed down by a test.
	closeConn func(network.Conn) error
	// clearTimeout is staleClearTimeout, raised by a test.
	clearTimeout time.Duration
}

// staleClearTimeout bounds how long a new page's GossipSub stream is held.
const staleClearTimeout = 2 * time.Second

// closeStaleWebRTCConns closes an older inbound webrtc-direct connection from
// a peer as soon as that peer dials in again over webrtc-direct.
//
// A browser that reloads comes back with the same key, so the same peer ID,
// while this node still holds the dead page's connection until WebRTC times
// it out (about 35 s). GossipSub keeps one outbound stream per peer: it keeps
// writing to the dead connection, and when that connection finally dies it
// clears every subscription the peer holds, including the SUBSCRIBE that came
// in on the new connection. The new page then gets no live messages. Closing
// the old connection at once moves that reset to the moment the page
// reconnects, and pubsubHost holds the page's SUBSCRIBE until it is over.
//
// Only webrtc-direct is touched: browsers reach the node only that way and a
// page holds one connection, while native peers may keep TCP and WebSocket
// connections side by side on purpose.
func closeStaleWebRTCConns(h host.Host) *staleConns {
	c := &staleConns{clearing: make(map[peer.ID]chan struct{}), closeConn: network.Conn.Close, clearTimeout: staleClearTimeout}
	c.notifiee = &network.NotifyBundle{ConnectedF: func(n network.Network, fresh network.Conn) {
		if fresh.Stat().Direction != network.DirInbound || !isWebRTCDirect(fresh) {
			return
		}
		for _, old := range n.ConnsToPeer(fresh.RemotePeer()) {
			if old == fresh || old.Stat().Direction != network.DirInbound || !isWebRTCDirect(old) {
				continue
			}
			if old.Stat().Opened.After(fresh.Stat().Opened) {
				continue
			}
			// Noted here, before the new connection accepts its first stream.
			if hasPubsubWriter(old) {
				c.noteClearing(old.RemotePeer())
			}
			// Close blocks on the transport; notifications must not.
			go func(conn network.Conn) { _ = c.closeConn(conn) }(old)
		}
	}}
	h.Network().Notify(c.notifiee)
	return c
}

// hasPubsubWriter reports whether GossipSub writes to the peer on conn.
func hasPubsubWriter(conn network.Conn) bool {
	return slices.ContainsFunc(conn.GetStreams(), func(s network.Stream) bool {
		return s.Stat().Direction == network.DirOutbound && slices.Contains(pubsub.GossipSubDefaultProtocols, s.Protocol())
	})
}

func (c *staleConns) noteClearing(p peer.ID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.clearing[p] == nil {
		c.clearing[p] = make(chan struct{})
	}
}

// cleared is called once GossipSub has dropped a peer's stream and state.
func (c *staleConns) cleared(p peer.ID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if done := c.clearing[p]; done != nil {
		close(done)
		delete(c.clearing, p)
	}
}

func (c *staleConns) waitCleared(p peer.ID) {
	c.mu.Lock()
	done := c.clearing[p]
	c.mu.Unlock()
	if done == nil {
		return
	}
	select {
	case <-done:
	case <-time.After(c.clearTimeout):
		c.cleared(p)
	}
}

// clearedTracer adds to the statistics that a peer's state is cleared.
type clearedTracer struct {
	*gossipStats
	stale *staleConns
}

func (t clearedTracer) OnClosedOutboundStream(p peer.ID) {
	t.gossipStats.OnClosedOutboundStream(p)
	t.stale.cleared(p)
}

// pubsubHost is the host as GossipSub sees it: an inbound GossipSub stream
// reaches it only after it has cleared the state of the peer's old connection.
type pubsubHost struct {
	host.Host
	stale *staleConns
}

func (h pubsubHost) SetStreamHandler(id protocol.ID, handler network.StreamHandler) {
	h.Host.SetStreamHandler(id, func(s network.Stream) {
		h.stale.waitCleared(s.Conn().RemotePeer())
		handler(s)
	})
}

// isWebRTCDirect asks the transport: a webrtc-direct connection's remote
// address is plain /udp/<port>, without the webrtc-direct component.
func isWebRTCDirect(conn network.Conn) bool {
	return conn.ConnState().Transport == "webrtc-direct"
}
