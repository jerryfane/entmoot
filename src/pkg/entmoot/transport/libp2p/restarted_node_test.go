package libp2ptransport

import (
	"context"
	"fmt"
	"net"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multiaddr"
)

// A node that is killed and starts again on the same address keeps the other
// node's webrtc-direct connection alive without being able to read it. The
// other node must replace it, or no live messages pass between the two.
func TestConnectionToAKilledNodeIsReplaced(t *testing.T) {
	every, timeout := dialedConnCheckInterval, dialedConnAnswerTimeout
	dialedConnCheckInterval, dialedConnAnswerTimeout = 500*time.Millisecond, time.Second
	defer func() { dialedConnCheckInterval, dialedConnAnswerTimeout = every, timeout }()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	// Earlier restarts that did not help must not hold this one up.
	pair, old := mustKilledPair(t, ctx, func(pair *livePair) {
		setLastRestart(pair.routers[1], pair.hosts[0].ID(), sessionRestartInterval, maxSessionRestartInterval)
	})
	waitUntil(t, "the dead connection is closed", old.IsClosed)
	waitUntil(t, "both nodes hold each other's subscription", pair.subscribed)
	pair.mustDeliverBothWays(t, ctx)
}

// A node whose webrtc-direct connection died may have another one. That stays
// if it lives, unless GossipSub still writes to the dead one.
func TestDeadConnectionBesideAnother(t *testing.T) {
	var asked atomic.Int64 // how often the slow node was asked
	for _, test := range []struct {
		name      string
		writer    bool // whether GossipSub writes to the dead connection
		otherDead bool
		asked     func(network.Stream) // what the node does when asked on the other
		restarts  bool
	}{
		{name: "unused"},
		{name: "used by GossipSub", writer: true, restarts: true},
		{name: "both dead", otherDead: true, restarts: true},
		{name: "other slow", asked: func(s network.Stream) {
			if asked.Add(1) > 1 {
				_ = s.Reset()
			}
		}},
		{name: "other closes when asked", asked: func(s network.Stream) { _ = s.Conn().Close() }, restarts: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			pair := mustUnconnectedPair(t, ctx, "/ip4/127.0.0.1/udp/0/webrtc-direct")
			_ = pair.routers[1].Close()
			_ = pair.hosts[1].Close()
			listen := "/ip4/127.0.0.1/tcp/0"
			if test.otherDead {
				listen = "/ip4/127.0.0.1/udp/0/webrtc-direct"
			}
			pair.mustStart(t, ctx, 1, listen)
			pair.routers[1].staleConns.crossedDials = time.Hour // keep both connections
			remote, local := pair.hosts[0], pair.hosts[1]
			otherAddrs := local.Addrs()
			var otherLink *udpLink
			if test.otherDead {
				var front multiaddr.Multiaddr
				otherLink, front = mustLinkTo(t, local)
				otherAddrs = []multiaddr.Multiaddr{front}
			}
			if !test.writer {
				failFirstIdentify(remote)
			}
			link, front := mustLinkTo(t, remote)
			if err := local.Connect(ctx, peer.AddrInfo{ID: remote.ID(), Addrs: []multiaddr.Multiaddr{front}}); err != nil {
				t.Fatal(err)
			}
			dead := local.Network().ConnsToPeer(remote.ID())[0]
			waitUntil(t, "the remote node's GossipSub stream is there", func() bool { return hasPubsubReader(dead) })
			if test.writer {
				waitUntil(t, "both nodes hold each other's subscription", pair.subscribed)
			}

			link.cut()
			if !test.writer {
				// libp2p opens a stream on the connection that has the most, so
				// what is left here could draw GossipSub to the dead one.
				for _, stream := range dead.GetStreams() {
					_ = stream.Reset()
				}
			}
			remote.Peerstore().ClearAddrs(local.ID()) // it would dial past the link
			if err := Redial(ctx, remote, peer.AddrInfo{ID: local.ID(), Addrs: otherAddrs}); err != nil {
				t.Fatal(err)
			}
			var other network.Conn
			waitUntil(t, "the new connection is there", func() bool {
				for _, conn := range local.Network().ConnsToPeer(remote.ID()) {
					if conn != dead && hasPubsubReader(conn) && (test.writer || hasPubsubWriter(conn)) {
						other = conn
					}
				}
				return other != nil
			})
			if test.otherDead {
				otherLink.cut()
				// The remote node dialled this one, so its own check closes it.
				_ = remote.Network().ClosePeer(local.ID())
			}
			if dead.IsClosed() || hasPubsubWriter(dead) != test.writer {
				t.Fatalf("dead connection closed %v, used by GossipSub %v", dead.IsClosed(), hasPubsubWriter(dead))
			}
			if test.asked != nil {
				remote.Network().SetStreamHandler(test.asked)
			}
			// What was sent before the cut may arrive late and count as an
			// answer, so one check may not be enough.
			waitUntil(t, "the dead connection is closed", func() bool {
				pair.routers[1].checkDialedConns(ctx, 500*time.Millisecond)
				return dead.IsClosed()
			})
			announced := pair.routers[1].filter.announced
			announced.mu.Lock()
			_, restarted := announced.restarted[remote.ID()]
			announced.mu.Unlock()
			if restarted != test.restarts || other.IsClosed() != test.restarts {
				t.Fatalf("restarted %v, other connection closed %v; want both %v", restarted, other.IsClosed(), test.restarts)
			}
			if test.asked != nil {
				return // the remote node serves no streams any more
			}
			waitUntil(t, "both nodes hold each other's subscription", func() bool {
				if restarted {
					// The node connects to its members for membership sync. That
					// leaves a living connection alone: to replace one that was
					// just made can lose a subscription for up to a minute.
					_ = remote.Connect(ctx, peer.AddrInfo{ID: local.ID(), Addrs: local.Addrs()})
				}
				return pair.subscribed()
			})
			pair.mustDeliverBothWays(t, ctx)
		})
	}
}

// Silence is no answer on any transport, though each has its own timeout error.
func TestSilentConnectionDoesNotAnswer(t *testing.T) {
	for _, listen := range []string{"/ip4/127.0.0.1/tcp/0", "/ip4/127.0.0.1/udp/0/quic-v1"} {
		t.Run(listen, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			pair := mustLivePair(t, ctx, listen)
			conn := pair.hosts[1].Network().ConnsToPeer(pair.hosts[0].ID())[0]
			if !connAnswers(ctx, conn, 5*time.Second) {
				t.Fatal("a living node does not answer")
			}
			pair.hosts[0].Network().SetStreamHandler(func(network.Stream) {})
			if connAnswers(ctx, conn, 300*time.Millisecond) {
				t.Fatal("silence counts as an answer")
			}
		})
	}
}

// A living node may answer too late on a slow link. Its connection must stay.
func TestConnectionToASlowNodeIsKept(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pair := mustLivePair(t, ctx, "/ip4/127.0.0.1/udp/0/webrtc-direct")
	conn := pair.hosts[1].Network().ConnsToPeer(pair.hosts[0].ID())[0]
	asked := make(chan struct{}, 16)
	pair.hosts[0].Network().SetStreamHandler(func(network.Stream) { asked <- struct{}{} })
	pair.routers[1].checkDialedConns(ctx, 500*time.Millisecond)
	if len(asked) == 0 {
		t.Fatal("the slow node was never asked")
	}
	if conn.IsClosed() {
		t.Fatal("closed the connection to a living node")
	}
}

// When the killed node dials in again itself, the other node closes its own old
// connection at once, unless the two may have dialled each other at the same
// moment.
func TestNodeThatDialsInAgainReplacesTheOldConnection(t *testing.T) {
	for _, test := range []struct {
		name     string
		window   time.Duration
		replaced bool
	}{
		{"old connection", 0, true},
		{"crossed dials", time.Hour, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			pair, old := mustKilledPair(t, ctx, func(pair *livePair) { pair.routers[1].staleConns.crossedDials = test.window })
			if err := pair.hosts[0].Connect(ctx, peer.AddrInfo{ID: pair.hosts[1].ID(), Addrs: pair.hosts[1].Addrs()}); err != nil {
				t.Fatal(err)
			}
			if !test.replaced {
				waitUntil(t, "the new connection is there", func() bool {
					return slices.ContainsFunc(pair.hosts[1].Network().ConnsToPeer(pair.hosts[0].ID()), func(conn network.Conn) bool {
						return conn.Stat().Direction == network.DirInbound
					})
				})
				time.Sleep(500 * time.Millisecond)
				if old.IsClosed() {
					t.Fatal("closed a connection that the other node may have kept")
				}
				return
			}
			waitUntil(t, "the old connection is closed", old.IsClosed)
			waitUntil(t, "both nodes hold each other's subscription", pair.subscribed)
			pair.mustDeliverBothWays(t, ctx)
		})
	}
}

// A webrtc-direct connection's goodbye goes out through the listener's socket,
// so every connection must be closed before the host closes that.
func TestHostClosesItsConnectionsFirst(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	inner, _, err := newHost(mustIdentity(t))
	if err != nil {
		t.Fatal(err)
	}
	recorder := &closeRecorder{Host: inner}
	node, err := trackIdentify(ctx, recorder)
	if err != nil {
		t.Fatal(err)
	}
	other, _, err := NewConfiguredHost(ctx, mustIdentity(t), HostConfig{ListenAddrs: []string{"/ip4/127.0.0.1/udp/0/webrtc-direct"}})
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if err := node.Connect(ctx, peer.AddrInfo{ID: other.ID(), Addrs: other.Addrs()}); err != nil {
		t.Fatal(err)
	}
	conn := node.Network().ConnsToPeer(other.ID())[0]
	recorder.closed = conn.IsClosed
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	if !recorder.first {
		t.Fatal("the host closed while a connection was still open")
	}
}

// closeRecorder notes whether a connection was closed before the host.
type closeRecorder struct {
	host.Host
	closed func() bool
	once   sync.Once
	first  bool
}

func (h *closeRecorder) Close() error {
	h.once.Do(func() { h.first = h.closed() })
	return h.Host.Close()
}

// mustKilledPair connects node 1 to node 0, then stops node 0 without its
// goodbye arriving and starts it again on the same address. It returns node
// 1's connection to the first run. prepare runs before the nodes connect.
func mustKilledPair(t *testing.T, ctx context.Context, prepare func(*livePair)) (*livePair, network.Conn) {
	t.Helper()
	pair := mustUnconnectedPair(t, ctx, "/ip4/127.0.0.1/udp/0/webrtc-direct")
	if prepare != nil {
		prepare(pair)
	}
	port := mustUDPPort(t, pair.hosts[0].Addrs()[0])
	link, front := mustLinkTo(t, pair.hosts[0])
	if err := pair.hosts[1].Connect(ctx, peer.AddrInfo{ID: pair.hosts[0].ID(), Addrs: []multiaddr.Multiaddr{front}}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "both nodes hold each other's subscription", pair.subscribed)
	old := pair.hosts[1].Network().ConnsToPeer(pair.hosts[0].ID())[0]

	link.cut()
	_ = pair.routers[0].Close()
	_ = pair.hosts[0].Close()
	pair.mustStart(t, ctx, 0, fmt.Sprintf("/ip4/127.0.0.1/udp/%d/webrtc-direct", port))
	link.restore(t)
	if old.IsClosed() {
		t.Fatal("the goodbye arrived")
	}
	return pair, old
}

// mustLinkTo returns a link to h's webrtc-direct listener and the address that
// leads through it.
func mustLinkTo(t *testing.T, h host.Host) (*udpLink, multiaddr.Multiaddr) {
	t.Helper()
	address := h.Addrs()[0]
	link := newUDPLink(t, mustUDPPort(t, address))
	_, tail := multiaddr.SplitFunc(address, func(c multiaddr.Component) bool { return c.Protocol().Code == multiaddr.P_WEBRTC_DIRECT })
	return link, multiaddr.StringCast(fmt.Sprintf("/ip4/127.0.0.1/udp/%d", link.port())).Encapsulate(tail)
}

func mustUDPPort(t *testing.T, address multiaddr.Multiaddr) int {
	t.Helper()
	value, err := address.ValueForProtocol(multiaddr.P_UDP)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(value)
	if err != nil {
		t.Fatal(err)
	}
	return port
}

// udpLink passes packets between one client and a local port, except while cut.
type udpLink struct {
	front, back *net.UDPConn

	mu     sync.Mutex
	client *net.UDPAddr
	isCut  bool

	drained chan struct{} // one value for each socket that read its own packet
}

func newUDPLink(t *testing.T, port int) *udpLink {
	t.Helper()
	loopback := net.IPv4(127, 0, 0, 1)
	front, err := net.ListenUDP("udp4", &net.UDPAddr{IP: loopback})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = front.Close() })
	back, err := net.ListenUDP("udp4", &net.UDPAddr{IP: loopback})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = back.Close() })
	l := &udpLink{front: front, back: back, drained: make(chan struct{}, 2)}
	node := &net.UDPAddr{IP: loopback, Port: port}
	go func() {
		buf := make([]byte, 1<<16)
		for {
			n, from, err := front.ReadFromUDP(buf)
			if err != nil {
				return
			}
			if from.Port == l.port() {
				l.drained <- struct{}{}
				continue
			}
			l.mu.Lock()
			l.client = from
			pass := !l.isCut
			l.mu.Unlock()
			if pass {
				_, _ = back.WriteToUDP(buf[:n], node)
			}
		}
	}()
	go func() {
		buf := make([]byte, 1<<16)
		for {
			n, from, err := back.ReadFromUDP(buf)
			if err != nil {
				return
			}
			if from.Port == back.LocalAddr().(*net.UDPAddr).Port {
				l.drained <- struct{}{}
				continue
			}
			l.mu.Lock()
			client, pass := l.client, !l.isCut
			l.mu.Unlock()
			if pass && client != nil {
				_, _ = front.WriteToUDP(buf[:n], client)
			}
		}
	}()
	return l
}

func (l *udpLink) port() int { return l.front.LocalAddr().(*net.UDPAddr).Port }

func (l *udpLink) cut() { l.setCut(true) }

// restore passes packets again, but none sent while the link was cut: those may
// still wait in a socket. Each socket sends itself a packet and so learns when
// it has read all that came before.
func (l *udpLink) restore(t *testing.T) {
	t.Helper()
	for _, socket := range []*net.UDPConn{l.front, l.back} {
		if _, err := socket.WriteTo(nil, socket.LocalAddr()); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		select {
		case <-l.drained:
		case <-time.After(10 * time.Second):
			t.Fatal("the link did not read what was sent while it was cut")
		}
	}
	l.setCut(false)
}

func (l *udpLink) setCut(cut bool) {
	l.mu.Lock()
	l.isCut = cut
	l.mu.Unlock()
}
