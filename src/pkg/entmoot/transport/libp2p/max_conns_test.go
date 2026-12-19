package libp2ptransport

import (
	"context"
	"testing"
	"time"

	libp2p "github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	rcmgr "github.com/libp2p/go-libp2p/p2p/host/resource-manager"
	multiaddr "github.com/multiformats/go-multiaddr"

	"entmoot/pkg/entmoot/keystore"
)

// An operator-set cap is the number of peers the host actually admits: the
// connection past it is refused, not admitted and trimmed later.
func TestConfiguredHostAdmitsExactlyItsMaxConnections(t *testing.T) {
	ctx := context.Background()
	identity, err := keystore.Generate()
	if err != nil {
		t.Fatal(err)
	}
	const limit = 3
	server, _, err := NewConfiguredHost(ctx, identity, HostConfig{
		ListenAddrs:    []string{"/ip4/127.0.0.1/tcp/0"},
		MaxConnections: limit,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	target := peer.AddrInfo{ID: server.ID(), Addrs: server.Addrs()}

	admitted := 0
	for range limit + 2 {
		client, err := libp2p.New(libp2p.NoListenAddrs)
		if err != nil {
			t.Fatal(err)
		}
		defer client.Close()
		dialCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		if client.Connect(dialCtx, target) == nil {
			admitted++
		}
		cancel()
	}
	if admitted != limit {
		t.Fatalf("a host capped at %d admitted %d of %d peers", limit, admitted, limit+2)
	}
	if got := len(server.Network().Peers()); got != limit {
		t.Fatalf("server holds %d peers, want %d", got, limit)
	}
}

// Raising the cap above the default is what a public browser lobby needs; the
// relay budget still goes on top of whatever the operator chose.
func TestConfiguredHostRaisedMaxConnectionsKeepsRelayBudgetOnTop(t *testing.T) {
	identity, err := keystore.Generate()
	if err != nil {
		t.Fatal(err)
	}
	raised, _, err := NewConfiguredHost(context.Background(), identity, HostConfig{
		ListenAddrs:    []string{"/ip4/127.0.0.1/tcp/0"},
		MaxConnections: 256,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer raised.Close()
	if got := systemConnLimit(t, raised); got != 256 {
		t.Fatalf("host with MaxConnections 256 admits %d connections", got)
	}

	relayPeer, err := keystore.Generate()
	if err != nil {
		t.Fatal(err)
	}
	relayBinding, err := BindingFromPublicKey(relayPeer.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	relaying, _, err := NewConfiguredHost(context.Background(), identity, HostConfig{
		ListenAddrs:    []string{"/ip4/127.0.0.1/tcp/0"},
		MaxConnections: 256,
		RelayService: &RelayServerConfig{AllowedPeers: []peer.ID{relayBinding.PeerID}, ReservationTTL: time.Hour, CircuitDuration: time.Minute,
			CircuitBytes: 1 << 20, MaxReservations: 128, MaxCircuitsPerPeer: 16, MaxReservationsPerIP: 8, MaxReservationsPerASN: 32},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer relaying.Close()
	if got := systemConnLimit(t, relaying); got != 257 {
		t.Fatalf("relaying host with MaxConnections 256 and one allowed peer admits %d connections, want 257", got)
	}
}

// On a small host the machine-scaled memory limit used to admit far fewer
// webrtc-direct browsers than -max-conns: each one reserves its SCTP buffer at
// medium priority. With the cap at 256 on a host scaled like a 2 GiB VPS,
// all 256 reservations must fit.
func TestHostResourceLimitsLetEveryCappedWebRTCConnectionReserveItsBuffer(t *testing.T) {
	const hostConns = 256
	smallHost := rcmgr.DefaultLimits.Scale(256<<20, 1024)
	manager, err := rcmgr.NewResourceManager(rcmgr.NewFixedLimiter(hostResourceLimits(hostConns, smallHost)))
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close()
	endpoint := multiaddr.StringCast("/ip4/127.0.0.1/udp/47004/webrtc-direct")
	for i := range hostConns {
		scope, err := manager.OpenConnection(network.DirInbound, false, endpoint)
		if err != nil {
			t.Fatalf("connection %d: open: %v", i, err)
		}
		// The listener reserves before the remote peer is known, then attaches it.
		if err := scope.ReserveMemory(webrtcConnReservation, network.ReservationPriorityMedium); err != nil {
			t.Fatalf("connection %d of %d could not reserve its webrtc buffer: %v", i+1, hostConns, err)
		}
		identity, err := keystore.Generate()
		if err != nil {
			t.Fatal(err)
		}
		binding, err := BindingFromPublicKey(identity.PublicKey)
		if err != nil {
			t.Fatal(err)
		}
		if err := scope.SetPeer(binding.PeerID); err != nil {
			t.Fatalf("connection %d: attach peer: %v", i+1, err)
		}
	}
}

func TestConfiguredHostRefusesOutOfRangeMaxConnections(t *testing.T) {
	identity, err := keystore.Generate()
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range []int{-1, MaxConnectionsCeiling + 1} {
		h, _, err := NewConfiguredHost(context.Background(), identity, HostConfig{
			ListenAddrs:    []string{"/ip4/127.0.0.1/tcp/0"},
			MaxConnections: n,
		})
		if err == nil {
			h.Close()
			t.Fatalf("MaxConnections %d was accepted", n)
		}
	}
}

// The listener attaches the remote peer only after DTLS and noise, so until
// then each reservation sits in the transient scope. In a reconnect storm
// every capped browser may be handshaking at once; all of them must still
// get their buffer (#282).
func TestHostResourceLimitsLetEveryCappedWebRTCHandshakeReserveAtOnce(t *testing.T) {
	const hostConns = 256
	smallHost := rcmgr.DefaultLimits.Scale(256<<20, 1024)
	manager, err := rcmgr.NewResourceManager(rcmgr.NewFixedLimiter(hostResourceLimits(hostConns, smallHost)))
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close()
	endpoint := multiaddr.StringCast("/ip4/127.0.0.1/udp/47004/webrtc-direct")
	for i := range hostConns {
		scope, err := manager.OpenConnection(network.DirInbound, false, endpoint)
		if err != nil {
			t.Fatalf("handshake %d of %d: open: %v", i+1, hostConns, err)
		}
		if err := scope.ReserveMemory(webrtcConnReservation, network.ReservationPriorityMedium); err != nil {
			t.Fatalf("handshake %d of %d could not reserve its webrtc buffer: %v", i+1, hostConns, err)
		}
	}
}

// Players behind one router, carrier NAT or school network share a public
// address. The per-address cap is what decides how many of them can join one
// node at once: go-libp2p's default of eight unless the operator raises it.
func TestPerIPLimitAdmitsConfiguredConnectionsFromOneAddress(t *testing.T) {
	endpoint := multiaddr.StringCast("/ip4/203.0.113.7/udp/4001/webrtc-direct")
	admitted := func(perIP int) int {
		resources, err := rcmgr.NewResourceManager(rcmgr.NewFixedLimiter(hostResourceLimits(256, rcmgr.DefaultLimits.AutoScale())), perIPLimits(perIP)...)
		if err != nil {
			t.Fatal(err)
		}
		defer resources.Close()
		n := 0
		for range 4 * perIP {
			scope, err := resources.OpenConnection(network.DirInbound, false, endpoint)
			if err != nil {
				break
			}
			defer scope.Done()
			n++
		}
		return n
	}
	if n := admitted(DefaultMaxConnectionsPerIP); n != DefaultMaxConnectionsPerIP {
		t.Fatalf("default admitted %d connections from one address, want %d", n, DefaultMaxConnectionsPerIP)
	}
	if n := admitted(40); n != 40 {
		t.Fatalf("-max-conns-per-ip 40 admitted %d connections from one address", n)
	}
}
