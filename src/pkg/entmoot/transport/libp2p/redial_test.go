package libp2ptransport

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/peerstore"
	"github.com/libp2p/go-libp2p/p2p/host/peerstore/pstoremem"
	"github.com/multiformats/go-multiaddr"
)

// lateCleanupPeerstore fixes the order of libp2p's clean-up after a disconnect
// and the Connect that runs beside it. The clean-up reads the addresses, which
// it keeps, and later deletes the temporary ones. Connect adds its address
// between the two, and dials after the deletion.
type lateCleanupPeerstore struct {
	peerstore.Peerstore
	peerstore.CertifiedAddrBook
	ctx                        context.Context
	armed                      chan struct{}
	read, added, deleted       chan struct{}
	readOnce, addOnce, delOnce sync.Once
}

func (s *lateCleanupPeerstore) await(done <-chan struct{}) {
	select {
	case <-done:
	case <-s.ctx.Done():
	}
}

func (s *lateCleanupPeerstore) isArmed() bool {
	select {
	case <-s.armed:
		return true
	default:
		return false
	}
}

func (s *lateCleanupPeerstore) AddAddrs(p peer.ID, addrs []multiaddr.Multiaddr, ttl time.Duration) {
	connect := ttl == peerstore.TempAddrTTL && s.isArmed()
	if connect {
		s.await(s.read)
	}
	s.Peerstore.AddAddrs(p, addrs, ttl)
	if connect {
		s.addOnce.Do(func() { close(s.added) })
		s.await(s.deleted)
	}
}

func (s *lateCleanupPeerstore) UpdateAddrs(p peer.ID, oldTTL, newTTL time.Duration) {
	if oldTTL == peerstore.ConnectedAddrTTL && s.isArmed() {
		// libp2p's first step after it read the addresses.
		s.readOnce.Do(func() { close(s.read) })
	}
	cleanup := oldTTL == peerstore.TempAddrTTL && newTTL == 0 && s.isArmed()
	if cleanup {
		s.await(s.added)
	}
	s.Peerstore.UpdateAddrs(p, oldTTL, newTTL)
	if cleanup {
		s.delOnce.Do(func() { close(s.deleted) })
	}
}

// libp2p handles the disconnect in the background, so its clean-up can come
// after Connect added the address again. The address must survive that.
func TestRedialKeepsTheAddress(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	remote, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = remote.Close() })
	inner, err := pstoremem.NewPeerstore()
	if err != nil {
		t.Fatal(err)
	}
	store := &lateCleanupPeerstore{
		Peerstore: inner, CertifiedAddrBook: inner, ctx: ctx,
		armed: make(chan struct{}), read: make(chan struct{}), added: make(chan struct{}), deleted: make(chan struct{}),
	}
	local, err := libp2p.New(libp2p.NoListenAddrs, libp2p.Peerstore(store))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = local.Close() })
	info := peer.AddrInfo{ID: remote.ID(), Addrs: remote.Addrs()}
	if err := local.Connect(ctx, info); err != nil {
		t.Fatal(err)
	}
	// As after a join over an address the remote does not announce.
	inner.ClearAddrs(remote.ID())
	close(store.armed)
	if err := Redial(ctx, local, info); err != nil {
		t.Fatal(err)
	}
	select {
	case <-store.deleted:
	default:
		t.Fatal("the clean-up did not run before the dial")
	}
}
