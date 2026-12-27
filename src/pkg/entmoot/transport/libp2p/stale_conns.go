package libp2ptransport

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-libp2p/p2p/protocol/ping"
	"github.com/multiformats/go-multistream"
	"github.com/pion/webrtc/v4"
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
	// crossedDials is crossedDialWindow, lowered by a test.
	crossedDials time.Duration
}

// staleClearTimeout bounds how long a new page's GossipSub stream is held.
const staleClearTimeout = 2 * time.Second

// crossedDialWindow is how much older than a peer's new connection our own to
// it must be to be stale. Two nodes that dial each other at the same moment
// would otherwise each close the connection the other keeps. It is libp2p's
// dial timeout, which is not exported: crossed dials cannot finish further
// apart.
const crossedDialWindow = 15 * time.Second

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
// The connection this node itself made to the peer is stale as well: a peer
// dials only when it has no connection. That happens when a node restarts and
// its goodbye is lost; see checkDialedConns for why nothing else notices.
//
// Only webrtc-direct is touched: browsers reach the node only that way and a
// page holds one connection, while native peers may keep TCP and WebSocket
// connections side by side on purpose.
func closeStaleWebRTCConns(h host.Host) *staleConns {
	c := &staleConns{clearing: make(map[peer.ID]chan struct{}), closeConn: network.Conn.Close, clearTimeout: staleClearTimeout, crossedDials: crossedDialWindow}
	c.notifiee = &network.NotifyBundle{ConnectedF: func(n network.Network, fresh network.Conn) {
		if fresh.Stat().Direction != network.DirInbound || !isWebRTCDirect(fresh) {
			return
		}
		for _, old := range n.ConnsToPeer(fresh.RemotePeer()) {
			if old == fresh || !isWebRTCDirect(old) {
				continue
			}
			olderBy := fresh.Stat().Opened.Sub(old.Stat().Opened)
			if olderBy < 0 {
				continue
			}
			if old.Stat().Direction == network.DirOutbound {
				if olderBy < c.crossedDials {
					continue
				}
				slog.Warn("libp2p: a node dialled in again, closing the old connection to it", slog.String("peer_id", old.RemotePeer().String()))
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
func hasPubsubWriter(conn network.Conn) bool { return hasPubsubStream(conn, network.DirOutbound) }

// hasPubsubReader reports whether the peer's GossipSub writes to this node on
// conn.
func hasPubsubReader(conn network.Conn) bool { return hasPubsubStream(conn, network.DirInbound) }

func hasPubsubStream(conn network.Conn, direction network.Direction) bool {
	return slices.ContainsFunc(conn.GetStreams(), func(s network.Stream) bool {
		return s.Stat().Direction == direction && slices.Contains(pubsub.GossipSubDefaultProtocols, s.Protocol())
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

// dialedConnCheckInterval is how often the router checks the webrtc-direct
// connections it made, and dialedConnAnswerTimeout how long it waits for each
// of two answers. Variables so tests can shorten them.
var (
	dialedConnCheckInterval = 30 * time.Second
	dialedConnAnswerTimeout = 10 * time.Second
)

func (r *LiveRouter) checkDialedConnsLoop(ctx context.Context, every, timeout time.Duration) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.checkDialedConns(ctx, timeout)
		}
	}
}

// checkDialedConns replaces each webrtc-direct connection this node made whose
// far end no longer answers.
//
// WebRTC does not notice when a node is restarted without a goodbye: the
// keepalive carries all a listener needs to answer it, so the new process on
// the same address keeps the old connection alive, though it cannot read
// anything sent on it. A connection the peer made needs no check: the peer's
// keepalives end with it.
//
// If the peer has another connection that answers, only the dead one is closed,
// unless GossipSub writes to the peer on it: when that stream ends, GossipSub
// forgets what the peer announced on the other one, so the session has to
// restart.
func (r *LiveRouter) checkDialedConns(ctx context.Context, timeout time.Duration) {
	var wg sync.WaitGroup
	for _, conn := range r.host.Network().Conns() {
		if conn.Stat().Direction != network.DirOutbound || !isWebRTCDirect(conn) {
			continue
		}
		wg.Go(func() {
			if connAnswersInTwo(ctx, conn, timeout) || ctx.Err() != nil {
				return
			}
			p := conn.RemotePeer()
			if !hasPubsubWriter(conn) && slices.ContainsFunc(r.host.Network().ConnsToPeer(p), func(other network.Conn) bool {
				// One that just closed fails at once, which counts as an answer.
				return other != conn && !other.Stat().Limited && connAnswersInTwo(ctx, other, timeout) && !other.IsClosed()
			}) {
				slog.Warn("libp2p: a connection no longer answers, closing it beside another", slog.String("peer_id", p.String()))
				_ = conn.Close()
				return
			}
			r.filter.announced.resetWait(p)
			r.restartSession(ctx, p, "libp2p: a connection no longer answers, replacing it")
		})
	}
	wg.Wait()
}

// connAnswersInTwo asks a second time before it calls a connection dead: on a
// slow link one answer may be late.
func connAnswersInTwo(ctx context.Context, conn network.Conn, timeout time.Duration) bool {
	return connAnswers(ctx, conn, timeout) || connAnswers(ctx, conn, timeout)
}

// connAnswers reports whether the far end answers on conn, be it with a
// refusal. Only silence counts as no answer: a connection that cannot open
// another stream is left to openStream. On a slow link the answer may queue
// behind other data for longer than timeout, so anything that arrives
// meanwhile counts too, even the receipt for what was sent here.
func connAnswers(ctx context.Context, conn network.Conn, timeout time.Duration) bool {
	before := bytesReceived(conn)
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	stream, err := conn.NewStream(ctx)
	if err == nil {
		defer stream.Reset()
		deadline, _ := ctx.Deadline()
		_ = stream.SetDeadline(deadline)
		err = multistream.SelectProtoOrFail(protocol.ID(ping.ID), stream)
	}
	// Each transport has its own error for a deadline.
	var expired interface{ Timeout() bool }
	silent := errors.As(err, &expired) && expired.Timeout()
	return !silent || bytesReceived(conn) > before
}

// bytesReceived returns what a webrtc-direct connection received from its far
// end. Keepalives do not count: they are not encrypted, so a process that does
// not know the connection answers them as well.
func bytesReceived(conn network.Conn) uint64 {
	var pc *webrtc.PeerConnection
	if !conn.As(&pc) {
		return 0
	}
	stats, _ := pc.GetStats()["sctpTransport"].(webrtc.SCTPTransportStats)
	return stats.BytesReceived
}

// isWebRTCDirect asks the transport: a webrtc-direct connection's remote
// address is plain /udp/<port>, without the webrtc-direct component.
func isWebRTCDirect(conn network.Conn) bool {
	return conn.ConnState().Transport == "webrtc-direct"
}
