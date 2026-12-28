package libp2ptransport

import (
	"context"
	"math"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/keystore"
	"entmoot/pkg/entmoot/membership"
	"entmoot/pkg/entmoot/signing"
	"entmoot/pkg/entmoot/store/storetest"
)

// Two nodes on one webrtc-direct connection, whose stream numbers one side has
// used up: that side's next request must work, and live messages must flow both
// ways afterwards.
func TestUsedUpWebRTCConnectionIsReplaced(t *testing.T) {
	for name, usedUp := range map[string]int{"the listening side": 0, "the dialling side": 1} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			pair := mustLivePair(t, ctx, "/ip4/127.0.0.1/udp/0/webrtc-direct")
			local, remote := pair.hosts[usedUp], pair.hosts[1-usedUp]
			local.Peerstore().AddAddrs(remote.ID(), remote.Addrs(), time.Hour)
			useUpStreamIDs(t, local.Network().ConnsToPeer(remote.ID()))
			if _, err := local.NewStream(ctx, remote.ID(), MembershipProtocol); err == nil || !streamIDsExhausted(err) {
				t.Fatalf("opening a stream on the used-up connection: %v, want go-libp2p's stream ID error", err)
			}

			self, err := PeerBinding(local, local.ID())
			if err != nil {
				t.Fatal(err)
			}
			info := peer.AddrInfo{ID: remote.ID(), Addrs: remote.Addrs()}
			if _, _, _, err := FetchMembership(ctx, local, info, pair.group, self.MemberID); err != nil {
				t.Fatalf("membership pull after the connection was used up: %v", err)
			}
			// past the time the replaced connection takes to be noticed
			time.Sleep(time.Second)
			pair.mustDeliverBothWays(t, ctx)
		})
	}
}

// A member behind NAT whose connection is used up cannot be dialled again. The
// node must remember that it closed the connection itself, or a seal takes the
// member for an offline one.
func TestUsedUpConnectionThatCannotBeRedialledIsRemembered(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pair := mustLivePair(t, ctx, "/ip4/127.0.0.1/udp/0/webrtc-direct")
	local, remote := pair.hosts[0], pair.hosts[1].ID()
	useUpStreamIDs(t, local.Network().ConnsToPeer(remote))
	local.Peerstore().ClearAddrs(remote)
	before := time.Now()
	if _, err := openStream(ctx, local, peer.AddrInfo{ID: remote}, HistoryProtocol); err == nil {
		t.Fatal("a peer without an address was dialled again")
	}
	if got := ClosedSince(local, before); !slices.Equal(got, []peer.ID{remote}) {
		t.Fatalf("recently closed peers = %v, want %s", got, remote)
	}
}

// A node whose own gossip stream to another node dies while the connection
// lives makes pubsub forget the other's subscription. The node must notice and
// repair it, also between nodes connected over webrtc-direct alone.
func TestLostSubscriptionIsRepaired(t *testing.T) {
	interval := resyncInterval
	resyncInterval = 300 * time.Millisecond
	defer func() { resyncInterval = interval }()
	for _, listen := range []string{"/ip4/127.0.0.1/udp/0/webrtc-direct", "/ip4/127.0.0.1/tcp/0"} {
		t.Run(listen, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			pair := mustLivePair(t, ctx, listen)
			other := pair.hosts[1].ID()
			pair.hosts[0].Peerstore().AddAddrs(other, pair.hosts[1].Addrs(), time.Hour)
			reset := 0
			for _, conn := range pair.hosts[0].Network().ConnsToPeer(other) {
				for _, stream := range conn.GetStreams() {
					if stream.Stat().Direction == network.DirOutbound && strings.HasPrefix(string(stream.Protocol()), "/meshsub/") {
						_ = stream.Reset()
						reset++
					}
				}
			}
			if reset == 0 {
				t.Fatal("no outbound gossip stream to reset")
			}
			waitUntil(t, "pubsub dropped the subscription", func() bool {
				return pair.routers[0].TopicStats()[pair.groupID].Subscribers == 0
			})
			waitUntil(t, "both nodes hold each other's subscription again", pair.subscribed)
			pair.mustDeliverBothWays(t, ctx)
		})
	}
}

// livePair is two nodes of one group; node 1 dials node 0.
type livePair struct {
	identities []*keystore.Identity
	groupID    entmoot.GroupID
	group      *membership.Group
	hosts      []host.Host
	routers    []*LiveRouter
	lives      []*LiveGroup
}

// mustUnconnectedPair returns the two nodes before they connect.
func mustUnconnectedPair(t *testing.T, ctx context.Context, listen string) *livePair {
	t.Helper()
	pair := &livePair{
		identities: []*keystore.Identity{mustIdentity(t), mustIdentity(t)},
		hosts:      make([]host.Host, 2), routers: make([]*LiveRouter, 2), lives: make([]*LiveGroup, 2),
	}
	pair.groupID, pair.group = mustOpenGroup(t, pair.identities[0], pair.identities[1])
	for i := range pair.identities {
		pair.mustStart(t, ctx, i, listen)
	}
	return pair
}

// mustStart starts node i, or a new run of it.
func (p *livePair) mustStart(t *testing.T, ctx context.Context, i int, listen string) {
	t.Helper()
	h, _, err := NewConfiguredHost(ctx, p.identities[i], HostConfig{ListenAddrs: []string{listen}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })
	router, err := NewLiveRouter(ctx, h, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = router.Close() })
	messages := storetest.New(t)
	live, err := router.AddGroup(ctx, LiveConfig{Host: h, GroupID: p.groupID, Group: p.group, Store: messages})
	if err != nil {
		t.Fatal(err)
	}
	server := &SyncServer{Host: h, Store: messages, Group: func(id entmoot.GroupID) (*membership.Group, bool) { return p.group, id == p.groupID }}
	if err := server.Install(); err != nil {
		t.Fatal(err)
	}
	p.hosts[i], p.routers[i], p.lives[i] = h, router, live
}

// mustLivePair returns the two nodes connected and subscribed to each other.
func mustLivePair(t *testing.T, ctx context.Context, listen string) *livePair {
	t.Helper()
	pair := mustUnconnectedPair(t, ctx, listen)
	if err := pair.hosts[1].Connect(ctx, peer.AddrInfo{ID: pair.hosts[0].ID(), Addrs: pair.hosts[0].Addrs()}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "both nodes hold each other's subscription", pair.subscribed)
	return pair
}

func (p *livePair) subscribed() bool {
	return p.routers[0].TopicStats()[p.groupID].Subscribers == 1 && p.routers[1].TopicStats()[p.groupID].Subscribers == 1
}

// mustDeliverBothWays publishes from each node until the other has a message.
func (p *livePair) mustDeliverBothWays(t *testing.T, ctx context.Context) {
	t.Helper()
	for from, live := range p.lives {
		waitUntil(t, "a live message crosses", func() bool {
			message := mustLiveMessage(t, ctx, p.groupID, p.group, p.identities[from])
			if _, err := live.Publish(ctx, message); err != nil {
				t.Fatal(err)
			}
			deadline := time.Now().Add(300 * time.Millisecond)
			for time.Now().Before(deadline) {
				if held, err := p.lives[1-from].cfg.Store.Has(ctx, p.groupID, message.ID); err != nil {
					t.Fatal(err)
				} else if held {
					return true
				}
				time.Sleep(10 * time.Millisecond)
			}
			return false
		})
	}
}

func waitUntil(t *testing.T, what string, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func mustLiveMessage(t *testing.T, ctx context.Context, groupID entmoot.GroupID, group *membership.Group, author *keystore.Identity) entmoot.Message {
	t.Helper()
	head := group.Canonical().ID
	info := mustNode(t, author)
	signer, err := signing.NewLocalSigner(info, author)
	if err != nil {
		t.Fatal(err)
	}
	message, err := signing.SignMessage(ctx, signer, entmoot.Message{
		Version: 2, GroupID: groupID, Author: info, Timestamp: time.Now().UnixMilli(),
		Topics: []string{"chat"}, Content: []byte("hello"), RosterHead: &head,
	})
	if err != nil {
		t.Fatal(err)
	}
	return message
}

// useUpStreamIDs sets the connections' next stream number past the last one.
// Opening 32767 streams instead takes about half a minute.
func useUpStreamIDs(t *testing.T, conns []network.Conn) {
	t.Helper()
	if len(conns) == 0 {
		t.Fatal("no connection to use up")
	}
	for _, conn := range conns {
		value := reflect.ValueOf(conn)
		for {
			for value.Kind() == reflect.Pointer || value.Kind() == reflect.Interface {
				value = value.Elem()
			}
			if next := value.FieldByName("nextStreamID"); next.IsValid() {
				(*atomic.Int32)(unsafe.Pointer(next.UnsafeAddr())).Store(math.MaxUint16 + 1)
				break
			}
			inner := value.FieldByName("conn")
			if !inner.IsValid() {
				inner = value.FieldByName("CapableConn")
			}
			if !inner.IsValid() {
				t.Fatalf("no nextStreamID in %s: go-libp2p changed", value.Type())
			}
			value = inner
		}
	}
}
