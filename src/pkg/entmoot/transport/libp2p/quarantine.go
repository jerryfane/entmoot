package libp2ptransport

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sort"
	"sync"
	"time"

	"entmoot/pkg/entmoot"
)

const (
	// maxQuarantinedMessages bounds how many messages one group holds for
	// unknown heads, and how many for unknown authors, while it catches up. A publisher that is ahead of us is a normal
	// race, but it must never become a way to make a receiver buffer without
	// limit.
	maxQuarantinedMessages = 64
	// maxQuarantinedHeads bounds how many distinct unknown heads are held, so
	// fabricated heads cannot fan the buffer out.
	maxQuarantinedHeads = 8
	// maxQuarantinedPerAuthor bounds what one unknown author can occupy, so a
	// removed member that keeps publishing leaves room for the newcomers.
	maxQuarantinedPerAuthor = 8
	// quarantineTTL bounds how long a held message waits for the membership
	// record that would authorize it. Membership sync runs every 15s
	// (membershipSyncInterval), so this window covers several rounds and a
	// head still unknown after it is not a race.
	quarantineTTL = 2 * time.Minute
)

// quarantinedMessage is one live message whose roster head or author this node
// does not know yet, kept with the time it arrived so it can expire.
type quarantinedMessage struct {
	message  entmoot.Message
	received time.Time
}

// rosterAheadQuarantine holds live messages that wait for membership this node
// has not synchronized yet: a roster head, or the join of an author. Each kind
// has a quarantine of its own, so neither can crowd out the other. Rejecting them outright loses messages whenever a
// membership change and a publish race, and penalises the sender's GossipSub
// score for being correct; holding them unbounded would be a memory sink. The
// buffer is bounded in messages, distinct keys and time, and is drained
// whenever the membership changes.
type rosterAheadQuarantine struct {
	mu   sync.Mutex
	byID map[entmoot.MessageID]struct{}
	// waiting is keyed by the head or member id the messages wait for.
	waiting         map[[32]byte][]quarantinedMessage
	maxKeys, perKey int
	count           int
	now             func() time.Time
}

func newRosterAheadQuarantine(now func() time.Time, maxKeys, perKey int) *rosterAheadQuarantine {
	if now == nil {
		now = time.Now
	}
	return &rosterAheadQuarantine{
		byID:    make(map[entmoot.MessageID]struct{}),
		waiting: make(map[[32]byte][]quarantinedMessage),
		maxKeys: maxKeys,
		perKey:  perKey,
		now:     now,
	}
}

func newHeadQuarantine(now func() time.Time) *rosterAheadQuarantine {
	return newRosterAheadQuarantine(now, maxQuarantinedHeads, maxQuarantinedMessages)
}

func newAuthorQuarantine(now func() time.Time) *rosterAheadQuarantine {
	return newRosterAheadQuarantine(now, maxQuarantinedMessages, maxQuarantinedPerAuthor)
}

// hold stores a message for retry once key is known. It reports false when the message is
// already held or a bound is reached, so the caller can tell "kept for retry"
// from "dropped".
func (q *rosterAheadQuarantine) hold(key [32]byte, message entmoot.Message) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.expireLocked()
	if _, held := q.byID[message.ID]; held {
		return false
	}
	held, known := q.waiting[key]
	if !known && len(q.waiting) >= q.maxKeys {
		return false
	}
	if q.count >= maxQuarantinedMessages || len(held) >= q.perKey {
		return false
	}
	q.waiting[key] = append(held, quarantinedMessage{message: message, received: q.now()})
	q.byID[message.ID] = struct{}{}
	q.count++
	return true
}

// expireLocked drops messages whose key stayed unknown past the TTL. q.mu must
// be held.
func (q *rosterAheadQuarantine) expireLocked() {
	cutoff := q.now().Add(-quarantineTTL)
	for key, held := range q.waiting {
		kept := held[:0]
		for _, item := range held {
			if item.received.Before(cutoff) {
				delete(q.byID, item.message.ID)
				q.count--
				continue
			}
			kept = append(kept, item)
		}
		if len(kept) == 0 {
			delete(q.waiting, key)
			continue
		}
		q.waiting[key] = kept
	}
}

// take removes and returns every held message whose key is known now, oldest arrival first so a drain does not reorder what a publisher sent.
// The others stay until they expire.
func (q *rosterAheadQuarantine) take(known func([32]byte) bool) []entmoot.Message {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.expireLocked()
	var ready []quarantinedMessage
	for key, held := range q.waiting {
		if !known(key) {
			continue
		}
		for _, item := range held {
			ready = append(ready, item)
			delete(q.byID, item.message.ID)
			q.count--
		}
		delete(q.waiting, key)
	}
	sort.SliceStable(ready, func(i, j int) bool {
		return ready[i].received.Before(ready[j].received)
	})
	out := make([]entmoot.Message, 0, len(ready))
	for _, item := range ready {
		out = append(out, item.message)
	}
	return out
}

// len reports how many messages are waiting, expiring stale entries first so a
// status reader never sees a gap that has already timed out.
func (q *rosterAheadQuarantine) len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.expireLocked()
	return q.count
}

// DrainQuarantine re-validates messages held for a roster head or an author
// this node did not know and stores the ones the synchronized roster
// authorizes. It returns how many were ingested and how many were dropped as
// unauthorized. Callers run it after the membership changed; messages whose
// head or author is still unknown keep waiting until they expire.
//
// A membership sync can adopt a checkpoint and several records at once, so by
// drain time a held message may name a checkpoint that is no longer canonical.
// It is still authentic history, authorised at the checkpoint it names, so it
// is verified as historical rather than discarded for being late.
func (g *LiveGroup) DrainQuarantine(ctx context.Context) (ingested int, dropped int) {
	if g == nil || g.quarantine == nil {
		return 0, 0
	}
	for {
		// Again until nothing is ready: membership may move while a message
		// is held anew for its author, and that change would find it in
		// neither buffer.
		ready := append(g.quarantine.take(g.known), g.newcomers.take(g.isMember)...)
		if len(ready) == 0 {
			break
		}
		for _, message := range ready {
			// Membership moved on since the message arrived, so re-run the full
			// check rather than trusting the earlier partial result.
			if err := g.authorizeDrained(message); err != nil {
				// The head may have arrived before the author's join. The live rule
				// tells that wait apart from a message that never becomes valid.
				if g.hold(message, VerifyLiveMessage(g.cfg.Group, message, g.now())) {
					continue
				}
				dropped++
				continue
			}
			inserted, err := g.cfg.Store.Put(ctx, g.cfg.GroupID, message)
			if err != nil {
				dropped++
				continue
			}
			if !inserted {
				continue
			}
			ingested++
			// Feeds get it now: the envelope was ignored on arrival, so the
			// validator never handed it to them.
			if data, err := json.Marshal(message); err == nil {
				g.deliverToFeeds(message.Topics, data)
			}
			if g.cfg.OnIngest != nil {
				g.cfg.OnIngest(message)
			}
		}
	}
	if ingested > 0 {
		slog.Info("libp2p: held messages ingested",
			slog.String("group_id", g.cfg.GroupID.String()), slog.Int("messages", ingested))
	}
	if dropped > 0 {
		// Silence would hide a message that never arrives.
		slog.Warn("libp2p: held messages dropped",
			slog.String("group_id", g.cfg.GroupID.String()), slog.Int("messages", dropped))
	}
	return ingested, dropped
}

// known reports whether this node can now place a cited head: a checkpoint it
// holds, or a record it holds. A message whose head is a record is refused by
// both rules since #291 (records are not roster heads); releasing it once the
// record arrives drops it now instead of holding it until it expires.
func (g *LiveGroup) known(head [32]byte) bool {
	return g.cfg.Group.HasCheckpoint(head) || g.cfg.Group.HasRecord(head)
}

func (g *LiveGroup) isMember(id [32]byte) bool { return g.cfg.Group.IsMemberID(id) }

// hold keeps a message that VerifyLiveMessage refused with err for a later
// drain, if membership this node does not have yet could still allow it. The
// caller drains afterwards: that membership may have arrived in between.
func (g *LiveGroup) hold(message entmoot.Message, err error) bool {
	switch {
	case g.quarantine == nil:
		return false
	case errors.Is(err, entmoot.ErrRosterHeadUnknown):
		return g.quarantine.hold(*message.RosterHead, message)
	case errors.Is(err, errAuthorUnknown):
		return g.newcomers.hold(*message.Author.MemberID, message)
	}
	return false
}

// authorizeDrained applies the historical rule, and the live rule as well while
// the held message still names the canonical checkpoint. The live rule alone
// looks at membership now, so it would accept what an author wrote before its
// join, which every node catching up from here refuses.
func (g *LiveGroup) authorizeDrained(message entmoot.Message) error {
	if err := VerifyHistoricalMessage(g.cfg.Group, message, g.now()); err != nil {
		return err
	}
	if *message.RosterHead == g.cfg.Group.Canonical().ID {
		if err := VerifyLiveMessage(g.cfg.Group, message, g.now()); err != nil {
			return err
		}
	}
	if g.cfg.Authorize != nil {
		return g.cfg.Authorize(message)
	}
	return nil
}

// QuarantinedMessages reports how many messages wait for membership. It
// exists so status output can show a synchronization gap instead of silence.
func (g *LiveGroup) QuarantinedMessages() int {
	if g == nil || g.quarantine == nil {
		return 0
	}
	return g.quarantine.len() + g.newcomers.len()
}
