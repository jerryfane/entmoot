package libp2ptransport

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"

	"entmoot/pkg/entmoot/membership"
)

// go-libp2p-pubsub sends a peer's subscriptions only when its stream to us
// opens and when it joins a topic, so one this node does not hold is gone for
// good: gossip between the two flows one way or not at all. It is lost when
//
//   - this node refused it, because it did not have the group yet or did not
//     know the peer as a member yet;
//   - pubsub dropped it: when the stream or the older of two connections to a
//     peer dies, it clears what the peer announced on the live one (upstream
//     issue 734).
//
// A browser resubscribes by itself; between nodes nothing else repairs it. So
// the router notes what each peer announced and, on a timer, restarts its
// session with a native peer whose announced subscription it should hold and
// does not: closing the connection and dialling again makes both sides
// announce their subscriptions afresh. A group added after its members
// connected is checked once more, since those announced it before the filter
// could note it. The filter itself stays members-only: gossipsub
// flood-publishes the node's own messages to every subscriber without asking
// the peer filter.

const (
	// maxAnnouncedTopicsPerPeer and maxAnnouncingPeers bound what the filter
	// notes; it notes only the groups this node has.
	maxAnnouncedTopicsPerPeer = 64
	maxAnnouncingPeers        = 256
	// sessionRestartInterval is the least time between two restarts of the
	// session with one peer.
	sessionRestartInterval = time.Minute
	sessionRedialTimeout   = 15 * time.Second
)

// resyncInterval is how often the router looks for announced subscriptions it
// should hold and does not. A variable so tests can shorten it.
var resyncInterval = 10 * time.Second

// lateSubscriptionGrace is how long after adding a group the router waits for
// its members' subscriptions before restarting the session with those it does
// not hold: members that join the topic after us announce it themselves, and a
// join's own reconnect re-announces.
var lateSubscriptionGrace = 2 * time.Second

// announcedSubs holds the topics each peer announced and did not take back.
type announcedSubs struct {
	mu sync.Mutex
	// byPeer maps a topic to whether the subscription was missing at the last
	// look. One look is not enough: a peer that is just reconnecting has not
	// announced itself again yet.
	byPeer    map[peer.ID]map[string]bool
	restarted map[peer.ID]time.Time
}

func newAnnouncedSubs() *announcedSubs {
	return &announcedSubs{byPeer: make(map[peer.ID]map[string]bool), restarted: make(map[peer.ID]time.Time)}
}

// note records an announced subscription; one the filter refused is missing
// from the start.
func (s *announcedSubs) note(p peer.ID, topic string, refused bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	topics, ok := s.byPeer[p]
	if !ok {
		if len(s.byPeer) >= maxAnnouncingPeers {
			return
		}
		topics = make(map[string]bool)
		s.byPeer[p] = topics
	}
	if _, noted := topics[topic]; noted || len(topics) < maxAnnouncedTopicsPerPeer {
		topics[topic] = refused
	}
}

// look records whether a noted subscription is missing now.
func (s *announcedSubs) look(p peer.ID, topic string, missing bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, noted := s.byPeer[p][topic]; noted {
		s.byPeer[p][topic] = missing
	}
}

func (s *announcedSubs) forget(p peer.ID, topic string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if topics, ok := s.byPeer[p]; ok {
		delete(topics, topic)
		if len(topics) == 0 {
			delete(s.byPeer, p)
		}
	}
}

func (s *announcedSubs) drop(p peer.ID) {
	s.mu.Lock()
	delete(s.byPeer, p)
	s.mu.Unlock()
}

func (s *announcedSubs) snapshot() map[peer.ID]map[string]bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[peer.ID]map[string]bool, len(s.byPeer))
	for p, topics := range s.byPeer {
		out[p] = maps.Clone(topics)
	}
	return out
}

// claimRestart reports whether the session with p may restart now, and if so
// records it and forgets what p announced: it announces that again.
func (s *announcedSubs) claimRestart(p peer.ID, now time.Time) bool {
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

// isNative reports whether p is known not to be a browser: it has a connection
// other than WebRTC-direct, the only kind a browser makes, or serves
// membership. Two nodes may well be connected over WebRTC-direct alone.
func isNative(h host.Host, p peer.ID) bool {
	for _, conn := range h.Network().ConnsToPeer(p) {
		if !isWebRTCDirect(conn) {
			return true
		}
	}
	return identifiedWith(h, p, MembershipProtocol)
}

func (r *LiveRouter) resyncLoop(ctx context.Context, every time.Duration) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.resyncAnnounced(ctx)
		}
	}
}

// resyncAnnounced restarts the session with each connected native peer that
// announced a subscription this node accepts and does not hold.
func (r *LiveRouter) resyncAnnounced(ctx context.Context) {
	announced := r.filter.announced
	for p, topics := range announced.snapshot() {
		if r.host.Network().Connectedness(p) != network.Connected {
			announced.drop(p)
			continue
		}
		if !isNative(r.host, p) {
			// a browser, or a peer whose Identify is still to come
			continue
		}
		restart := false
		for topic, wasMissing := range topics {
			if !r.filter.peerAllowed(p, topic) {
				continue
			}
			missing := !slices.Contains(r.pubsub.ListPeers(topic), p)
			announced.look(p, topic, missing)
			restart = restart || missing && wasMissing
		}
		if restart && announced.claimRestart(p, time.Now()) {
			slog.Warn("libp2p: a peer's subscription was lost or refused, restarting the connection",
				slog.String("peer_id", p.String()))
			go r.restartSession(ctx, p)
		}
	}
}

// resyncNewGroup restarts, after grace, the session with each connected
// native member of a group just added whose subscription the node does not
// hold: one it announced before the node had the group was refused. A
// connected peer that is not a member yet, or not known to be native yet, is
// noted as refused for the group, so the timer restarts it once it is.
func (r *LiveRouter) resyncNewGroup(ctx context.Context, topic string, group *membership.Group, grace time.Duration) {
	select {
	case <-ctx.Done():
		return
	case <-time.After(grace):
	}
	held := r.pubsub.ListPeers(topic)
	for _, p := range r.host.Network().Peers() {
		if slices.Contains(held, p) {
			continue
		}
		if !isNative(r.host, p) || !peerIsMember(r.host, group, p) {
			r.filter.announced.note(p, topic, true)
			continue
		}
		if r.filter.announced.claimRestart(p, time.Now()) {
			go r.restartSession(ctx, p)
		}
	}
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
