package libp2ptransport

import (
	"slices"
	"sync"

	"github.com/libp2p/go-libp2p/core/event"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
)

// identifiedHost records the live connections on which Identify succeeded.
// libp2p closes IdentifyWait whether Identify succeeded or failed, and the
// peerstore keeps a peer's protocol list across reconnects, so only a success
// on the current connection shows that list is current.
type identifiedHost struct {
	host.Host
	events   event.Subscription
	notifiee *network.NotifyBundle

	mu         sync.Mutex
	identified map[network.Conn]struct{}
}

// identifyStatus is implemented by every host NewHost and NewConfiguredHost
// return.
type identifyStatus interface {
	identifiedOn(network.Conn) bool
}

func trackIdentify(h host.Host) (*identifiedHost, error) {
	events, err := h.EventBus().Subscribe(new(event.EvtPeerIdentificationCompleted))
	if err != nil {
		return nil, err
	}
	tracked := &identifiedHost{Host: h, events: events, identified: make(map[network.Conn]struct{})}
	tracked.notifiee = &network.NotifyBundle{DisconnectedF: func(_ network.Network, conn network.Conn) {
		tracked.mu.Lock()
		delete(tracked.identified, conn)
		tracked.mu.Unlock()
	}}
	h.Network().Notify(tracked.notifiee)
	go func() {
		for e := range events.Out() {
			conn := e.(event.EvtPeerIdentificationCompleted).Conn
			tracked.mu.Lock()
			// A connection closed before its event arrived has already had
			// its disconnect notification.
			if !conn.IsClosed() {
				tracked.identified[conn] = struct{}{}
			}
			tracked.mu.Unlock()
		}
	}()
	return tracked, nil
}

func (h *identifiedHost) identifiedOn(conn network.Conn) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	_, ok := h.identified[conn]
	return ok
}

func (h *identifiedHost) Close() error {
	h.Host.Network().StopNotify(h.notifiee)
	_ = h.events.Close()
	return h.Host.Close()
}

// IdentifiedWithout reports whether Identify succeeded on every live
// connection to id, relay circuits included, and the peer's protocol list
// lacks proto. A disconnected peer, or one whose Identify is pending or
// failed on a current connection, may serve proto under a list it has since
// outgrown, so it is not reported. Hosts not built by NewHost or
// NewConfiguredHost report false.
func IdentifiedWithout(h host.Host, id peer.ID, proto protocol.ID) bool {
	status, ok := h.(identifyStatus)
	conns := h.Network().ConnsToPeer(id)
	if !ok || len(conns) == 0 {
		return false
	}
	for _, conn := range conns {
		if !status.identifiedOn(conn) {
			return false
		}
	}
	known, err := h.Peerstore().GetProtocols(id)
	return err == nil && len(known) > 0 && !slices.Contains(known, proto)
}
