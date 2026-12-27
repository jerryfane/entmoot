package libp2ptransport

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-libp2p/p2p/protocol/identify"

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
//     issue 734);
//   - Identify failed: libp2p tries it once per connection, and pubsub opens
//     its stream to a peer only after it, so neither side gets messages. The
//     side that failed may not know that the peer is a node, or that anything
//     was announced, so the side that dialled repairs this too.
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
	// notes; it notes only the groups this node has. There is room for as many
	// peers as -max-conns allows; a relay service's budget comes on top of that
	// and is not counted.
	maxAnnouncedTopicsPerPeer = 64
	maxAnnouncingPeers        = MaxConnectionsCeiling
	// sessionRestartInterval is the least time between two restarts of the
	// session with one peer. It doubles, up to maxSessionRestartInterval, while
	// restarts do not help: each one cuts off what else the connection carries.
	// A dead connection carries nothing, so replacing it waits no longer.
	sessionRestartInterval    = time.Minute
	maxSessionRestartInterval = 10 * time.Minute
	sessionRedialTimeout      = 15 * time.Second
)

// resyncInterval is how often the router looks for announced subscriptions it
// should hold and does not. A variable so tests can shorten it.
var resyncInterval = 10 * time.Second

// identifyGrace is the age from which a connection without an Identify answer
// will not get one: libp2p allows one timeout to open the stream and another
// to read the answer. A variable so tests can shorten it.
var identifyGrace = 2 * identify.DefaultTimeout

// lateSubscriptionGrace is how long after adding a group the router waits for
// its members' subscriptions before restarting the session with those it does
// not hold: members that join the topic after us announce it themselves, and a
// join's own reconnect re-announces.
var lateSubscriptionGrace = 2 * time.Second

// announcedSubs holds the topics each peer announced and did not take back.
type announcedSubs struct {
	mu        sync.Mutex
	byPeer    map[peer.ID]map[string]announcedSub
	restarted map[peer.ID]sessionRestart
	// restartWait is sessionRestartInterval, unless a test shortens it.
	restartWait time.Duration
}

// sessionRestart is the last restart of the session with a peer and how long
// the next one has to wait.
type sessionRestart struct {
	at   time.Time
	wait time.Duration
}

type announcedSub struct {
	// missing is whether the subscription was missing at the last look. One
	// look is not enough: a peer that is just reconnecting has not announced
	// itself again yet.
	missing bool
	// guessed is when this node added the group, if the peer may have announced
	// it before that, and zero if it was seen to announce it. A browser on a
	// feed never does.
	guessed time.Time
}

func newAnnouncedSubs() *announcedSubs {
	return &announcedSubs{
		byPeer:      make(map[peer.ID]map[string]announcedSub),
		restarted:   make(map[peer.ID]sessionRestart),
		restartWait: sessionRestartInterval,
	}
}

// note records an announced subscription; one the filter refused is missing
// from the start.
func (s *announcedSubs) note(p peer.ID, topic string, sub announcedSub) {
	s.mu.Lock()
	defer s.mu.Unlock()
	topics, ok := s.byPeer[p]
	if !ok {
		if len(s.byPeer) >= maxAnnouncingPeers {
			return
		}
		topics = make(map[string]announcedSub)
		s.byPeer[p] = topics
	}
	before, noted := topics[topic]
	if noted || len(topics) < maxAnnouncedTopicsPerPeer {
		if noted && before.guessed.IsZero() {
			sub.guessed = time.Time{}
		}
		topics[topic] = sub
	}
}

// look records whether a noted subscription is missing now.
func (s *announcedSubs) look(p peer.ID, topic string, missing bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if sub, noted := s.byPeer[p][topic]; noted {
		sub.missing = missing
		s.byPeer[p][topic] = sub
	}
}

func (s *announcedSubs) forget(p peer.ID, topic string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.removeLocked(p, topic)
}

// forgetGuess forgets a subscription guessed at the given time, unless the peer
// has announced it since.
func (s *announcedSubs) forgetGuess(p peer.ID, topic string, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if sub, noted := s.byPeer[p][topic]; noted && sub.guessed.Equal(at) {
		s.removeLocked(p, topic)
	}
}

func (s *announcedSubs) removeLocked(p peer.ID, topic string) {
	delete(s.byPeer[p], topic)
	if len(s.byPeer[p]) == 0 {
		delete(s.byPeer, p)
	}
}

func (s *announcedSubs) drop(p peer.ID) {
	s.mu.Lock()
	delete(s.byPeer, p)
	s.mu.Unlock()
}

func (s *announcedSubs) snapshot() map[peer.ID]map[string]announcedSub {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[peer.ID]map[string]announcedSub, len(s.byPeer))
	for p, topics := range s.byPeer {
		out[p] = maps.Clone(topics)
	}
	return out
}

// claimRestart reports whether the session with p may restart now, and if so
// records it and forgets what p announced: it announces that again. A restart
// helped if the session was seen working after it (see resetWait), or if no
// other was wanted for as long again as the next had to wait.
func (s *announcedSubs) claimRestart(p peer.ID, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	maps.DeleteFunc(s.restarted, func(_ peer.ID, last sessionRestart) bool { return now.Sub(last.at) >= 2*last.wait })
	wait := s.restartWait
	if last, ok := s.restarted[p]; ok {
		if now.Sub(last.at) < last.wait {
			return false
		}
		wait = min(2*last.wait, maxSessionRestartInterval)
	}
	s.restarted[p] = sessionRestart{at: now, wait: wait}
	delete(s.byPeer, p)
	return true
}

// resetWait makes the next restart of the session with p wait no longer than
// usual: the session works, or its connection is dead.
func (s *announcedSubs) resetWait(p peer.ID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if last, ok := s.restarted[p]; ok {
		last.wait = s.restartWait
		s.restarted[p] = last
	}
}

// isNative reports whether p is known not to be a browser: it has a connection
// other than WebRTC-direct, the only kind a browser makes, or one this node
// made, as a browser cannot be dialled, or serves membership. Two nodes may
// well be connected over WebRTC-direct alone.
func isNative(h host.Host, p peer.ID) bool {
	for _, conn := range h.Network().ConnsToPeer(p) {
		if !isWebRTCDirect(conn) || conn.Stat().Direction == network.DirOutbound {
			return true
		}
	}
	return identifiedWith(h, p, MembershipProtocol)
}

// identifyOverdue reports whether every connection to p is at least grace old,
// so that none can still be waiting for its Identify answer.
func identifyOverdue(h host.Host, p peer.ID, grace time.Duration) bool {
	return !slices.ContainsFunc(h.Network().ConnsToPeer(p), func(conn network.Conn) bool {
		return time.Since(conn.Stat().Opened) < grace
	})
}

// openedAfter reports whether every connection to p is younger than at.
func openedAfter(h host.Host, p peer.ID, at time.Time) bool {
	return !slices.ContainsFunc(h.Network().ConnsToPeer(p), func(conn network.Conn) bool {
		return !conn.Stat().Opened.After(at)
	})
}

func (r *LiveRouter) resyncLoop(ctx context.Context, every, grace time.Duration) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	var oneWay map[peer.ID]bool
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.resyncAnnounced(ctx, grace)
			oneWay = r.resyncDialled(ctx, grace, oneWay)
		}
	}
}

// resyncAnnounced restarts the session with each connected peer that announced
// a subscription this node accepts and does not hold, unless it is known to be
// a browser. One whose Identify failed may be either; a browser reconnects by
// itself. A subscription only guessed for such a peer is left to resyncDialled
// on the other side: a browser on a feed would be cut off for nothing.
func (r *LiveRouter) resyncAnnounced(ctx context.Context, grace time.Duration) {
	announced := r.filter.announced
	for p, topics := range announced.snapshot() {
		if r.host.Network().Connectedness(p) != network.Connected {
			announced.drop(p)
			continue
		}
		native := isNative(r.host, p)
		if !native {
			// Browsers would fill the notes; a peer whose Identify is still to
			// come may be a node.
			if IdentifiedWithout(r.host, p, MembershipProtocol) {
				announced.drop(p)
				continue
			}
			if !identifyOverdue(r.host, p, grace) {
				continue
			}
		}
		restart, held, lost := false, false, false
		for topic, sub := range topics {
			guessed := !sub.guessed.IsZero()
			if guessed && openedAfter(r.host, p, sub.guessed) {
				// It announced everything again since, and this was not in it.
				announced.forgetGuess(p, topic, sub.guessed)
				continue
			}
			if guessed && !native || !r.filter.peerAllowed(p, topic) {
				continue
			}
			missing := !slices.Contains(r.pubsub.ListPeers(topic), p)
			announced.look(p, topic, missing)
			restart = restart || missing && sub.missing
			held, lost = held || !missing, lost || missing
		}
		if restart {
			go r.restartSession(ctx, p, "libp2p: a peer's subscription was lost or refused, restarting the connection")
		} else if held && !lost && pubsubBothWays(r.host.Network().ConnsToPeer(p)) {
			announced.resetWait(p)
		}
	}
}

// pubsubBothWays reports whether pubsub has a stream to the peer and one from
// it on conns.
func pubsubBothWays(conns []network.Conn) bool {
	return slices.ContainsFunc(conns, hasPubsubWriter) && slices.ContainsFunc(conns, hasPubsubReader)
}

// resyncDialled restarts the session with each group member this node dialled
// when pubsub has no stream to it or none from it, on two looks in a row: one
// of the two could not identify the other. Only the side that dialled knows for
// certain that both are nodes. It returns the peers found so at this look;
// before are those of the last one.
func (r *LiveRouter) resyncDialled(ctx context.Context, grace time.Duration, before map[peer.ID]bool) map[peer.ID]bool {
	oneWay := make(map[peer.ID]bool)
	for _, p := range r.host.Network().Peers() {
		conns := r.host.Network().ConnsToPeer(p)
		dialled := slices.ContainsFunc(conns, func(conn network.Conn) bool { return conn.Stat().Direction == network.DirOutbound })
		if !dialled || r.host.Network().Connectedness(p) != network.Connected ||
			pubsubBothWays(conns) ||
			!identifyOverdue(r.host, p, grace) || hasNoPubsub(r.host, p) || !r.filter.knowsMember(p) {
			continue
		}
		oneWay[p] = true
		if before[p] {
			go r.restartSession(ctx, p, "libp2p: no live messages can pass to or from a node, restarting the connection")
		}
	}
	return oneWay
}

// hasNoPubsub reports whether p said that it does not speak GossipSub.
func hasNoPubsub(h host.Host, p peer.ID) bool {
	return !slices.ContainsFunc(pubsub.GossipSubDefaultProtocols, func(id protocol.ID) bool { return !IdentifiedWithout(h, p, id) })
}

// resyncNewGroup restarts, after grace, the session with each connected
// native member of a group just added whose subscription the node does not
// hold: one it announced before the node had the group was refused. Each such
// peer is noted as refused for the group, so the timer restarts it later if it
// is not a member yet, not known to be native yet, or was restarted just now.
// A member that does not run the group is restarted once for nothing: nothing
// tells the two apart. One that connected after the group was added is left
// alone: the filter saw all it announced.
func (r *LiveRouter) resyncNewGroup(ctx context.Context, topic string, group *membership.Group, grace time.Duration) {
	added := time.Now()
	select {
	case <-ctx.Done():
		return
	case <-time.After(grace):
	}
	held := r.pubsub.ListPeers(topic)
	for _, p := range r.host.Network().Peers() {
		if slices.Contains(held, p) || openedAfter(r.host, p, added) {
			continue
		}
		r.filter.announced.note(p, topic, announcedSub{missing: true, guessed: added})
		if isNative(r.host, p) && peerIsMember(r.host, group, p) {
			go r.restartSession(ctx, p, "libp2p: a member's subscription to a new group is missing, restarting the connection")
		}
	}
}

// restartSession redials p and logs why, unless its last restart was too short
// a time ago (see claimRestart). A peer this node cannot dial comes back by
// itself: nodes dial their group's members for membership sync.
func (r *LiveRouter) restartSession(ctx context.Context, p peer.ID, why string) {
	if !r.filter.announced.claimRestart(p, time.Now()) {
		return
	}
	slog.Warn(why, slog.String("peer_id", p.String()), slog.Bool("known_node", isNative(r.host, p)))
	dialCtx, cancel := context.WithTimeout(ctx, sessionRedialTimeout)
	defer cancel()
	_ = Redial(dialCtx, r.host, peer.AddrInfo{ID: p, Addrs: r.host.Peerstore().Addrs(p)})
}
