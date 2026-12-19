package libp2ptransport

import (
	"context"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"

	"entmoot/pkg/entmoot/membership"
)

// A SUBSCRIBE this node refuses, because it does not have the group yet or
// does not know the peer as a member yet, is gone for good: go-libp2p-pubsub
// sends a peer's subscriptions only when its stream to us opens and when it
// joins a topic. Between nodes nothing else repairs it (a browser resubscribes
// by itself), so the node that adds a group after its peers never holds their
// subscriptions and gossip between them flows one way or not at all.
//
// So once such a subscription would be accepted, the router restarts its
// session with the peer: closing the connection and dialling again makes both
// sides announce their subscriptions afresh, now checked against what each
// holds. Two cases: a group added after its members connected (after adding
// it, every connected native member that the node holds no subscription from
// gets a restart), and a peer that becomes a member later (the filter notes
// refusals for the groups the node has, and the router looks at them on a
// timer). The filter itself stays members-only: gossipsub flood-publishes the
// node's own messages to every subscriber without asking the peer filter.

const (
	// maxRefusedTopicsPerPeer and maxRefusedPeers bound what the filter notes;
	// it notes only the groups this node has.
	maxRefusedTopicsPerPeer = 8
	maxRefusedPeers         = 256
	// sessionRestartInterval is the least time between two restarts of the
	// session with one peer.
	sessionRestartInterval = time.Minute
	sessionRedialTimeout   = 15 * time.Second
)

// refusedResyncInterval is how often the router looks for refused
// subscriptions that would now be accepted (a roster change). A variable so
// tests can shorten it.
var refusedResyncInterval = 10 * time.Second

// lateSubscriptionGrace is how long after adding a group the router waits for
// its members' subscriptions before restarting the session with those it does
// not hold: members that join the topic after us announce it themselves, and a
// join's own reconnect re-announces.
var lateSubscriptionGrace = 2 * time.Second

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

// resyncNewGroup restarts, after grace, the session with each connected
// native member of a group just added whose subscription the node does not
// hold: one it announced before the node had the group was refused. A
// connected native peer that is not a member yet is noted as refused for the
// group, so the timer restarts it once it is one.
func (r *LiveRouter) resyncNewGroup(ctx context.Context, topic string, group *membership.Group, grace time.Duration) {
	select {
	case <-ctx.Done():
		return
	case <-time.After(grace):
	}
	held := r.pubsub.ListPeers(topic)
	for _, p := range r.host.Network().Peers() {
		if holdsSubscription(held, p) || browserOnly(r.host, p) {
			continue
		}
		if !peerIsMember(r.host, group, p) {
			r.filter.refused.note(p, topic)
			continue
		}
		if r.filter.refused.claimRestart(p, time.Now()) {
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
