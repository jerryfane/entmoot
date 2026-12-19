package libp2ptransport

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
)

// A SUBSCRIBE this node refuses, because it does not have the group yet or
// does not know the peer as a member yet, is gone for good: go-libp2p-pubsub
// sends a peer's subscriptions only when its stream to us opens and when it
// joins a topic. Between nodes nothing else repairs it (a browser resubscribes
// by itself), so the node that adds a group after its peers never holds their
// subscriptions and gossip between them flows one way or not at all.
//
// So the filter notes what it refused from native peers, and once such a
// subscription would be accepted, the router restarts its session with the
// peer: closing the connection and dialling again makes both sides announce
// their subscriptions afresh, now checked against what each holds. The filter
// itself stays members-only: gossipsub flood-publishes the node's own messages
// to every subscriber without asking the peer filter.

const (
	groupTopicPrefix = "/entmoot/group/2/"
	// maxRefusedTopicsPerPeer and maxRefusedPeers bound what the filter notes.
	maxRefusedTopicsPerPeer = 8
	maxRefusedPeers         = 256
	// sessionRestartInterval is the least time between two restarts of the
	// session with one peer.
	sessionRestartInterval = time.Minute
	sessionRedialTimeout   = 15 * time.Second
)

// refusedResyncInterval is how often the router looks for refused
// subscriptions that would now be accepted (a roster change); adding a group
// looks at once. A variable so tests can shorten it.
var refusedResyncInterval = 10 * time.Second

type refusedSubs struct {
	mu        sync.Mutex
	byPeer    map[peer.ID]map[string]struct{}
	restarted map[peer.ID]time.Time
}

func newRefusedSubs() *refusedSubs {
	return &refusedSubs{byPeer: make(map[peer.ID]map[string]struct{}), restarted: make(map[peer.ID]time.Time)}
}

func (s *refusedSubs) note(p peer.ID, topic string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	topics, ok := s.byPeer[p]
	if !ok {
		if len(s.byPeer) >= maxRefusedPeers {
			return
		}
		topics = make(map[string]struct{})
		s.byPeer[p] = topics
	}
	if len(topics) < maxRefusedTopicsPerPeer {
		topics[topic] = struct{}{}
	}
}

func (s *refusedSubs) forget(p peer.ID, topic string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if topics, ok := s.byPeer[p]; ok {
		delete(topics, topic)
		if len(topics) == 0 {
			delete(s.byPeer, p)
		}
	}
}

func (s *refusedSubs) drop(p peer.ID) {
	s.mu.Lock()
	delete(s.byPeer, p)
	s.mu.Unlock()
}

func (s *refusedSubs) snapshot() map[peer.ID][]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[peer.ID][]string, len(s.byPeer))
	for p, topics := range s.byPeer {
		for topic := range topics {
			out[p] = append(out[p], topic)
		}
	}
	return out
}

// claimRestart reports whether the session with p may restart now, and if so
// records it and forgets p's refused subscriptions: the fresh announcements
// note again whatever is still refused.
func (s *refusedSubs) claimRestart(p peer.ID, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for q, at := range s.restarted {
		if now.Sub(at) >= sessionRestartInterval {
			delete(s.restarted, q)
		}
	}
	if _, recent := s.restarted[p]; recent {
		return false
	}
	s.restarted[p] = now
	delete(s.byPeer, p)
	return true
}

func isGroupTopic(topic string) bool {
	return strings.HasPrefix(topic, groupTopicPrefix)
}

// browserOnly reports whether every connection to p is WebRTC-direct, as a
// browser's are.
func browserOnly(h host.Host, p peer.ID) bool {
	conns := h.Network().ConnsToPeer(p)
	for _, conn := range conns {
		if !isWebRTCDirect(conn) {
			return false
		}
	}
	return len(conns) > 0
}

func (r *LiveRouter) resyncLoop(ctx context.Context, every time.Duration) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.resyncRefused(ctx)
		}
	}
}

// resyncRefused restarts the session with each connected peer that has a
// refused subscription this node would now accept and does not hold.
func (r *LiveRouter) resyncRefused(ctx context.Context) {
	refused := r.filter.refused
	for p, topics := range refused.snapshot() {
		if r.host.Network().Connectedness(p) != network.Connected {
			refused.drop(p)
			continue
		}
		restart := false
		for _, topic := range topics {
			if !r.filter.peerAllowed(p, topic) {
				continue
			}
			if holdsSubscription(r.pubsub.ListPeers(topic), p) {
				refused.forget(p, topic)
				continue
			}
			restart = true
		}
		if restart && refused.claimRestart(p, time.Now()) {
			go r.restartSession(ctx, p)
		}
	}
}

func holdsSubscription(peers []peer.ID, p peer.ID) bool {
	for _, q := range peers {
		if q == p {
			return true
		}
	}
	return false
}

// restartSession closes every connection to p and dials it again, so both
// sides open new pubsub streams and announce their subscriptions afresh. A
// peer this node cannot dial comes back by itself: nodes dial their group's
// members for membership sync.
func (r *LiveRouter) restartSession(ctx context.Context, p peer.ID) {
	addrs := r.host.Peerstore().Addrs(p)
	_ = r.host.Network().ClosePeer(p)
	if len(addrs) == 0 {
		return
	}
	dialCtx, cancel := context.WithTimeout(ctx, sessionRedialTimeout)
	defer cancel()
	_ = r.host.Connect(dialCtx, peer.AddrInfo{ID: p, Addrs: addrs})
}
