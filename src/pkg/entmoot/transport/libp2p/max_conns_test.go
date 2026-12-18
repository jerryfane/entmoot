package libp2ptransport

import (
	"context"
	"testing"
	"time"

	libp2p "github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/peer"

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
