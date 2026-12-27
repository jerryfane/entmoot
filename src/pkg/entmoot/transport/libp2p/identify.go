package libp2ptransport

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/event"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
)

// identifiedHost records, for each live connection, the protocols the peer
// advertised in the last successful Identify (or push) on it. The shared
// peerstore list is no evidence: libp2p closes IdentifyWait whether Identify
// succeeded or failed, the list survives reconnects, and a peerstore that
// refuses a long list keeps the old one while libp2p still reports success.
type identifiedHost struct {
	host.Host
	events   event.Subscription
	notifiee *network.NotifyBundle

	mu         sync.Mutex
	advertised map[network.Conn][]protocol.ID
	closed     map[peer.ID]time.Time
}

// closedNotesKept bounds the memory of closed peers. It only has to be longer
// than any ClosedSince caller looks back.
const closedNotesKept = time.Hour

func (h *identifiedHost) noteClosed(id peer.ID, now time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	maps.DeleteFunc(h.closed, func(_ peer.ID, at time.Time) bool { return now.Sub(at) >= closedNotesKept })
	h.closed[id] = now
}

// ClosedSince lists the peers whose connection this node itself closed after
// since to replace it (see Redial), connected again or not. Such a peer was
// reachable, so its absence does not mean that it is offline. It remembers an
// hour (closedNotesKept); since must not lie further back.
func ClosedSince(h host.Host, since time.Time) []peer.ID {
	tracked, ok := h.(*identifiedHost)
	if !ok {
		return nil
	}
	tracked.mu.Lock()
	defer tracked.mu.Unlock()
	var out []peer.ID
	for id, at := range tracked.closed {
		if at.After(since) {
			out = append(out, id)
		}
	}
	return out
}

// trackIdentify wraps the host a constructor returns, after every other
// wrapper, and closes it once ctx ends. On error it closes h.
func trackIdentify(ctx context.Context, h host.Host) (host.Host, error) {
	events, err := h.EventBus().Subscribe(new(event.EvtPeerIdentificationCompleted))
	if err != nil {
		_ = h.Close()
		return nil, fmt.Errorf("libp2p: track identify: %w", err)
	}
	tracked := &identifiedHost{Host: h, events: events, advertised: make(map[network.Conn][]protocol.ID), closed: make(map[peer.ID]time.Time)}
	tracked.notifiee = &network.NotifyBundle{DisconnectedF: func(_ network.Network, conn network.Conn) {
		tracked.mu.Lock()
		delete(tracked.advertised, conn)
		tracked.mu.Unlock()
	}}
	h.Network().Notify(tracked.notifiee)
	go func() {
		for e := range events.Out() {
			completed := e.(event.EvtPeerIdentificationCompleted)
			tracked.mu.Lock()
			// A connection closed before its event arrived has already had
			// its disconnect notification.
			if !completed.Conn.IsClosed() {
				tracked.advertised[completed.Conn] = completed.Protocols
			}
			tracked.mu.Unlock()
		}
	}()
	go func() {
		<-ctx.Done()
		_ = tracked.Close()
	}()
	return tracked, nil
}

// Close says goodbye to every peer before it closes the host. libp2p closes
// the listeners' sockets at the same time as the connections, and a
// webrtc-direct connection's goodbye is lost when its socket goes first.
func (h *identifiedHost) Close() error {
	h.Host.Network().StopNotify(h.notifiee)
	_ = h.events.Close()
	var wg sync.WaitGroup
	for _, conn := range h.Host.Network().Conns() {
		wg.Go(func() { _ = conn.Close() })
	}
	wg.Wait()
	return h.Host.Close()
}

// identifiedWith reports whether an Identify answer on a live connection to id
// advertised proto.
func identifiedWith(h host.Host, id peer.ID, proto protocol.ID) bool {
	tracked, ok := h.(*identifiedHost)
	if !ok {
		return false
	}
	conns := h.Network().ConnsToPeer(id)
	tracked.mu.Lock()
	defer tracked.mu.Unlock()
	return slices.ContainsFunc(conns, func(conn network.Conn) bool {
		return slices.Contains(tracked.advertised[conn], proto)
	})
}

// unidentified reports whether id is connected and no live connection to it
// has an Identify answer. Hosts not built by NewHost or NewConfiguredHost
// report false.
func unidentified(h host.Host, id peer.ID) bool {
	tracked, ok := h.(*identifiedHost)
	conns := h.Network().ConnsToPeer(id)
	if !ok || len(conns) == 0 {
		return false
	}
	tracked.mu.Lock()
	defer tracked.mu.Unlock()
	return !slices.ContainsFunc(conns, func(conn network.Conn) bool {
		_, identified := tracked.advertised[conn]
		return identified
	})
}

// IdentifiedWithout reports whether Identify succeeded on every live
// connection to id, relay circuits included, and none of those Identify
// answers advertised proto. A disconnected peer, or one with a connection
// whose Identify is pending or failed, is not reported: it may serve proto
// now. Hosts not built by NewHost or NewConfiguredHost report false.
func IdentifiedWithout(h host.Host, id peer.ID, proto protocol.ID) bool {
	tracked, ok := h.(*identifiedHost)
	conns := h.Network().ConnsToPeer(id)
	if !ok || len(conns) == 0 {
		return false
	}
	tracked.mu.Lock()
	defer tracked.mu.Unlock()
	for _, conn := range conns {
		protocols, identified := tracked.advertised[conn]
		if !identified || slices.Contains(protocols, proto) {
			return false
		}
	}
	return true
}
