package libp2ptransport

import (
	"context"
	"fmt"
	"net"
	"slices"
	"strconv"
	"sync"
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
	address := pair.hosts[0].Addrs()[0]
	port := mustUDPPort(t, address)
	link := newUDPLink(t, port)
	_, tail := multiaddr.SplitFunc(address, func(c multiaddr.Component) bool { return c.Protocol().Code == multiaddr.P_WEBRTC_DIRECT })
	front := multiaddr.StringCast(fmt.Sprintf("/ip4/127.0.0.1/udp/%d", link.port())).Encapsulate(tail)
	if err := pair.hosts[1].Connect(ctx, peer.AddrInfo{ID: pair.hosts[0].ID(), Addrs: []multiaddr.Multiaddr{front}}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "both nodes hold each other's subscription", pair.subscribed)
	old := pair.hosts[1].Network().ConnsToPeer(pair.hosts[0].ID())[0]

	link.cut()
	_ = pair.routers[0].Close()
	_ = pair.hosts[0].Close()
	pair.mustStart(t, ctx, 0, fmt.Sprintf("/ip4/127.0.0.1/udp/%d/webrtc-direct", port))
	link.restore()
	if old.IsClosed() {
		t.Fatal("the goodbye arrived")
	}
	return pair, old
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
	l := &udpLink{front: front, back: back}
	node := &net.UDPAddr{IP: loopback, Port: port}
	go func() {
		buf := make([]byte, 1<<16)
		for {
			n, from, err := front.ReadFromUDP(buf)
			if err != nil {
				return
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
			n, _, err := back.ReadFromUDP(buf)
			if err != nil {
				return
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

func (l *udpLink) cut()     { l.setCut(true) }
func (l *udpLink) restore() { l.setCut(false) }

func (l *udpLink) setCut(cut bool) {
	l.mu.Lock()
	l.isCut = cut
	l.mu.Unlock()
}
