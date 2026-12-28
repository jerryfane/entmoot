package libp2ptransport

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pubsubpb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/membership"
	"entmoot/pkg/entmoot/store"
)

const (
	groupTopicDomain       = "entmoot/topic/v2\x00"
	pubsubEnvelopeDomain   = "entmoot/pubsub-envelope/v2\x00"
	maxPubSubEnvelopeBytes = 384 << 10
)

// DeliveryState reports how an accepted message reaches the other members.
type DeliveryState string

const (
	// DeliveryPublished: stored here and gossiped live.
	DeliveryPublished DeliveryState = "published"
	// DeliveryPendingHistory: stored here, not gossiped; other members fetch
	// it on their next history catch-up from this node.
	DeliveryPendingHistory DeliveryState = "pending_history"
	// DeliveryAlreadyStored: this node already held the message.
	DeliveryAlreadyStored DeliveryState = "already_stored"
)

type LiveConfig struct {
	Host      host.Host
	GroupID   entmoot.GroupID
	Group     *membership.Group
	Store     store.MessageStore
	OnIngest  func(entmoot.Message)
	Authorize func(entmoot.Message) error
	Now       func() time.Time
	// CommitWindow, when positive, lets the validator accept a received
	// message without waiting for the store. Messages received within a
	// window are stored together at its end, so one transaction carries many
	// of them, and OnIngest fires once they are committed. A crash loses at
	// most a window of accepted messages, which catch-up fetches again from
	// other members; a message the store refuses has already been relayed.
	// Zero stores each message before accepting it.
	CommitWindow time.Duration
}

const (
	// liveCommitBatch flushes a commit window early once this many messages
	// wait, the most the store puts in one transaction.
	liveCommitBatch = 64
	// maxDeferredMessages bounds messages accepted but not yet stored. Past
	// it the validator stores before accepting again, so a store slower than
	// the inbound rate throttles pubsub as it does without a window, rather
	// than growing a backlog.
	maxDeferredMessages = 4 * liveCommitBatch
)

type validatedLiveMessage struct {
	message  entmoot.Message
	inserted bool
}

// LiveRouter owns the single GossipSub instance installed on a libp2p host.
// Group topics share this router so their protocol handlers never overwrite
// each other.
type LiveRouter struct {
	host   host.Host
	pubsub *pubsub.PubSub
	filter *memberSubscriptionFilter
	// staleConns closes a reloaded browser's dead connection; see
	// closeStaleWebRTCConns.
	staleConns *staleConns
	stats      *gossipStats
	cancel     context.CancelFunc
	closeOnce  sync.Once

	// unready is the SyncServer.Unready of a feed's group lookup. Optional.
	unready func() bool

	// groups are the live groups a feed may follow.
	groupsMu sync.RWMutex
	groups   map[entmoot.GroupID]*LiveGroup
}

// LiveGroup owns one authorized topic on its host's shared GossipSub router.
type LiveGroup struct {
	cfg          LiveConfig
	router       *LiveRouter
	ownedRouter  *LiveRouter
	topicName    string
	topic        *pubsub.Topic
	subscription *pubsub.Subscription
	ctx          context.Context
	cancel       context.CancelFunc
	done         chan struct{}
	// quarantine holds messages for unknown heads, newcomers for unknown authors.
	quarantine *rosterAheadQuarantine
	newcomers  *rosterAheadQuarantine
	closeOnce  sync.Once

	// deferred holds messages accepted under CommitWindow and not yet
	// handed to the store; flushTimer ends the current window.
	deferredMu sync.Mutex
	deferred   []entmoot.Message
	flushTimer *time.Timer
	closed     bool
	// outstanding holds deferred messages whose Put has not returned.
	outstanding map[entmoot.MessageID]struct{}
	flushes     sync.WaitGroup

	// feeds are the open FeedProtocol streams following this group.
	feedsMu      sync.RWMutex
	feeds        map[*liveFeed]struct{}
	feedsPerPeer map[peer.ID]int
}

func GroupTopic(groupID entmoot.GroupID) string {
	hash := sha256.New()
	_, _ = hash.Write([]byte(groupTopicDomain))
	_, _ = hash.Write(groupID[:])
	return "/entmoot/group/2/" + base64.RawURLEncoding.EncodeToString(hash.Sum(nil))
}

// NewLiveRouter installs live delivery on h. unready reports whether the node
// may not have added, or already closed, a group it has; nil means never.
func NewLiveRouter(ctx context.Context, h host.Host, unready func() bool) (*LiveRouter, error) {
	if h == nil {
		return nil, errors.New("libp2p: host is required for live delivery")
	}
	routerCtx, cancel := context.WithCancel(ctx)
	filter := &memberSubscriptionFilter{host: h, groups: make(map[string]*membership.Group), announced: newAnnouncedSubs()}
	params := pubsub.DefaultGossipSubParams()
	params.D = 4
	params.Dlo = 2
	params.Dhi = 6
	params.Dout = 1
	params.HeartbeatInterval = time.Second
	// A browser forwards nothing, so one outside the mesh learns of a message
	// only from this node's announcements. Announce to all of them, not to a
	// random quarter, and twice, in case one announcement is dropped.
	params.GossipFactor = 1
	params.HistoryGossip = 2
	stale := closeStaleWebRTCConns(h)
	stats := &gossipStats{}
	ps, err := pubsub.NewGossipSub(routerCtx, pubsubHost{Host: h, stale: stale},
		pubsub.WithMessageSignaturePolicy(pubsub.StrictSign),
		pubsub.WithMessageIdFn(envelopeMessageID),
		pubsub.WithGossipSubParams(params),
		pubsub.WithValidateThrottle(64),
		pubsub.WithValidateQueueSize(128),
		pubsub.WithPeerOutboundQueueSize(128),
		pubsub.WithSubscriptionFilter(filter),
		pubsub.WithPeerFilter(filter.peerAllowed),
		pubsub.WithRawTracer(clearedTracer{gossipStats: stats, stale: stale}),
	)
	if err != nil {
		h.Network().StopNotify(stale.notifiee)
		cancel()
		return nil, fmt.Errorf("libp2p: create GossipSub: %w", err)
	}
	router := &LiveRouter{host: h, pubsub: ps, filter: filter, staleConns: stale, stats: stats, cancel: cancel, unready: unready, groups: make(map[entmoot.GroupID]*LiveGroup)}
	h.SetStreamHandler(FeedProtocol, router.handleFeed)
	go router.resyncLoop(routerCtx, resyncInterval, identifyGrace)
	go router.checkDialedConnsLoop(routerCtx, dialedConnCheckInterval, dialedConnAnswerTimeout)
	return router, nil
}

func (r *LiveRouter) AddGroup(ctx context.Context, cfg LiveConfig) (*LiveGroup, error) {
	if r == nil || r.pubsub == nil || cfg.Host != r.host || cfg.Group == nil || cfg.Store == nil {
		return nil, errors.New("libp2p: router host, roster and store are required for live delivery")
	}
	localBinding, err := hostBinding(cfg.Host)
	if err != nil || !cfg.Group.IsMemberID(localBinding.MemberID) {
		return nil, fmt.Errorf("libp2p: local host is not a current group member")
	}
	topicName := GroupTopic(cfg.GroupID)
	if !r.filter.add(topicName, cfg.Group) {
		return nil, fmt.Errorf("libp2p: group topic is already active")
	}
	liveCtx, cancel := context.WithCancel(ctx)
	group := &LiveGroup{
		cfg: cfg, router: r, topicName: topicName, ctx: liveCtx, cancel: cancel, done: make(chan struct{}),
		quarantine: newHeadQuarantine(cfg.Now), newcomers: newAuthorQuarantine(cfg.Now),
		feeds: make(map[*liveFeed]struct{}), feedsPerPeer: make(map[peer.ID]int),
	}
	if err := r.pubsub.RegisterTopicValidator(topicName, group.validate,
		pubsub.WithValidatorConcurrency(8)); err != nil {
		r.filter.remove(topicName)
		cancel()
		return nil, fmt.Errorf("libp2p: register topic validator: %w", err)
	}
	topic, err := r.pubsub.Join(topicName)
	if err != nil {
		_ = r.pubsub.UnregisterTopicValidator(topicName)
		r.filter.remove(topicName)
		cancel()
		return nil, fmt.Errorf("libp2p: join group topic: %w", err)
	}
	subscription, err := topic.Subscribe()
	if err != nil {
		_ = topic.Close()
		_ = r.pubsub.UnregisterTopicValidator(topicName)
		r.filter.remove(topicName)
		cancel()
		return nil, fmt.Errorf("libp2p: subscribe group topic: %w", err)
	}
	group.topic = topic
	group.subscription = subscription
	go group.consume(liveCtx)
	r.groupsMu.Lock()
	r.groups[cfg.GroupID] = group
	r.groupsMu.Unlock()
	// members that announced this topic before the node had it were refused
	go r.resyncNewGroup(liveCtx, topicName, cfg.Group, lateSubscriptionGrace)
	return group, nil
}

// NewLiveGroup is a single-group convenience used by focused callers and
// tests. Multi-group runtimes must create one LiveRouter and call AddGroup.
func NewLiveGroup(ctx context.Context, cfg LiveConfig) (*LiveGroup, error) {
	router, err := NewLiveRouter(ctx, cfg.Host, nil)
	if err != nil {
		return nil, err
	}
	group, err := router.AddGroup(ctx, cfg)
	if err != nil {
		_ = router.Close()
		return nil, err
	}
	group.ownedRouter = router
	return group, nil
}

// TopicStats is one live group's topic as GossipSub holds it now.
type TopicStats struct {
	// Subscribers counts peers whose SUBSCRIBE this node holds for the topic:
	// other nodes and gossip-mode browsers.
	Subscribers int
	// ConnectedMembers counts connected peers that are group members:
	// subscribers, feed-mode browsers (they never subscribe) and members whose
	// SUBSCRIBE this node does not hold.
	ConnectedMembers int
}

// TopicStats returns, per live group, how many peers are subscribed to its
// topic and how many connected peers are members.
func (r *LiveRouter) TopicStats() map[entmoot.GroupID]TopicStats {
	r.groupsMu.RLock()
	groups := make([]*LiveGroup, 0, len(r.groups))
	for _, group := range r.groups {
		groups = append(groups, group)
	}
	r.groupsMu.RUnlock()
	connected := r.host.Network().Peers()
	out := make(map[entmoot.GroupID]TopicStats, len(groups))
	for _, group := range groups {
		stats := TopicStats{Subscribers: len(group.topic.ListPeers())}
		for _, p := range connected {
			if peerIsMember(r.host, group.cfg.Group, p) {
				stats.ConnectedMembers++
			}
		}
		out[group.cfg.GroupID] = stats
	}
	return out
}

// TakeGossipStats returns what GossipSub did since the previous call (or since
// the router started) and starts a new interval. It is for one periodic reader.
func (r *LiveRouter) TakeGossipStats() GossipStats {
	return r.stats.take()
}

func (r *LiveRouter) Close() error {
	if r == nil {
		return nil
	}
	r.closeOnce.Do(func() {
		r.host.RemoveStreamHandler(FeedProtocol)
		r.host.Network().StopNotify(r.staleConns.notifiee)
		r.cancel()
	})
	return nil
}

func envelopeMessageID(message *pubsubpb.Message) string {
	hash := sha256.New()
	_, _ = hash.Write([]byte(pubsubEnvelopeDomain))
	_, _ = hash.Write(message.GetData())
	return string(hash.Sum(nil))
}

func (g *LiveGroup) now() time.Time {
	if g.cfg.Now != nil {
		return g.cfg.Now()
	}
	return time.Now()
}

func (g *LiveGroup) validate(_ context.Context, _ peer.ID, envelope *pubsub.Message) pubsub.ValidationResult {
	if envelope == nil || len(envelope.Data) == 0 || len(envelope.Data) > maxPubSubEnvelopeBytes {
		return pubsub.ValidationReject
	}
	local, err := hostBinding(g.cfg.Host)
	if err != nil || !g.cfg.Group.IsMemberID(local.MemberID) {
		return pubsub.ValidationReject
	}
	var message entmoot.Message
	decoder := json.NewDecoder(bytes.NewReader(envelope.Data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&message); err != nil {
		return pubsub.ValidationReject
	}
	if message.GroupID != g.cfg.GroupID || message.Author.MemberID == nil {
		return pubsub.ValidationReject
	}
	binding, err := BindingFromPublicKey(message.Author.EntmootPubKey)
	if err != nil || binding.MemberID != *message.Author.MemberID || binding.PeerID != envelope.GetFrom() {
		return pubsub.ValidationReject
	}
	if err := VerifyLiveMessage(g.cfg.Group, message, g.now()); err != nil {
		// A message naming a roster head or an author we do not know yet is a
		// race with a membership change, not a bad message. Hold it, ignore
		// the envelope so it is neither propagated nor counted against the
		// sender, and retry once the membership changes.
		if g.hold(message, err) {
			g.DrainQuarantine(context.Background())
			return pubsub.ValidationIgnore
		}
		return pubsub.ValidationReject
	}
	if g.cfg.Authorize != nil && envelope.GetFrom() != g.cfg.Host.ID() {
		if err := g.cfg.Authorize(message); err != nil {
			return pubsub.ValidationReject
		}
	}
	if g.cfg.CommitWindow > 0 && g.storeLater(message) {
		// OnIngest fires from the flush, after the commit.
		g.deliverToFeeds(message.Topics, envelope.Data)
		return pubsub.ValidationAccept
	}
	inserted, err := g.cfg.Store.Put(context.Background(), g.cfg.GroupID, message)
	if err != nil {
		return pubsub.ValidationReject
	}
	envelope.ValidatorData = validatedLiveMessage{message: message, inserted: inserted}
	g.deliverToFeeds(message.Topics, envelope.Data)
	return pubsub.ValidationAccept
}

// storeLater queues a validated message for the current commit window. It
// reports false once the group is closing, or while maxDeferredMessages
// wait for the store, so the caller stores it at once.
func (g *LiveGroup) storeLater(message entmoot.Message) bool {
	g.deferredMu.Lock()
	defer g.deferredMu.Unlock()
	if g.closed {
		return false
	}
	if _, queued := g.outstanding[message.ID]; queued {
		// Already waiting or being stored: queuing it again would only
		// grow the backlog past its cap.
		return true
	}
	if len(g.outstanding) >= maxDeferredMessages {
		return false
	}
	if g.outstanding == nil {
		g.outstanding = make(map[entmoot.MessageID]struct{})
	}
	g.outstanding[message.ID] = struct{}{}
	g.deferred = append(g.deferred, message)
	switch {
	case len(g.deferred) >= liveCommitBatch:
		if g.flushTimer != nil {
			g.flushTimer.Stop()
			g.flushTimer = nil
		}
		g.flushLocked()
	case g.flushTimer == nil:
		var timer *time.Timer
		timer = time.AfterFunc(g.cfg.CommitWindow, func() {
			g.deferredMu.Lock()
			defer g.deferredMu.Unlock()
			// A window already flushed early, or by Close, is not this
			// timer's to end any more.
			if g.flushTimer != timer {
				return
			}
			g.flushTimer = nil
			g.flushLocked()
		})
		g.flushTimer = timer
	}
	return true
}

// Deferred reports whether a message was accepted live and is waiting for
// its commit window. The store does not hold it yet, but callers deciding
// whether it is new must treat it as held: storing it again would charge
// its author's rate budget a second time.
func (g *LiveGroup) Deferred(id entmoot.MessageID) bool {
	g.deferredMu.Lock()
	defer g.deferredMu.Unlock()
	_, ok := g.outstanding[id]
	return ok
}

// flushLocked hands the window's messages to the store, concurrently so its
// group commit shares transactions among them. Callers hold deferredMu.
func (g *LiveGroup) flushLocked() {
	batch := g.deferred
	g.deferred = nil
	if len(batch) == 0 {
		return
	}
	g.flushes.Add(1)
	go func() {
		defer g.flushes.Done()
		var wg sync.WaitGroup
		for _, message := range batch {
			wg.Go(func() {
				inserted, err := g.cfg.Store.Put(context.Background(), g.cfg.GroupID, message)
				g.deferredMu.Lock()
				delete(g.outstanding, message.ID)
				g.deferredMu.Unlock()
				if err != nil {
					// Already relayed; catch-up fetches it again from
					// another member.
					slog.Warn("libp2p: store deferred live message",
						slog.String("group_id", g.cfg.GroupID.String()),
						slog.String("message_id", message.ID.String()),
						slog.String("err", err.Error()))
					return
				}
				if inserted && g.cfg.OnIngest != nil {
					g.cfg.OnIngest(message)
				}
			})
		}
		wg.Wait()
	}()
}

func (g *LiveGroup) consume(ctx context.Context) {
	defer close(g.done)
	for {
		envelope, err := g.subscription.Next(ctx)
		if err != nil {
			return
		}
		validated, ok := envelope.ValidatorData.(validatedLiveMessage)
		if ok && validated.inserted && g.cfg.OnIngest != nil {
			g.cfg.OnIngest(validated.message)
		}
	}
}

func (g *LiveGroup) Publish(ctx context.Context, message entmoot.Message) (DeliveryState, error) {
	if message.GroupID != g.cfg.GroupID {
		return "", errors.New("libp2p: publish group mismatch")
	}
	binding, err := BindingFromPublicKey(message.Author.EntmootPubKey)
	if err != nil || binding.PeerID != g.cfg.Host.ID() || message.Author.MemberID == nil || binding.MemberID != *message.Author.MemberID {
		return "", errors.New("libp2p: publisher identity does not match local host")
	}
	if err := VerifyLiveMessage(g.cfg.Group, message, g.now()); err != nil {
		return "", err
	}
	inserted, err := g.authorizeAndStore(ctx, message)
	if err != nil {
		return "", err
	}
	if !inserted {
		return DeliveryAlreadyStored, nil
	}
	payload, err := json.Marshal(message)
	if err != nil {
		return DeliveryPendingHistory, err
	}
	if len(payload) > maxPubSubEnvelopeBytes {
		return DeliveryPendingHistory, errors.New("libp2p: live envelope exceeds limit")
	}
	if err := g.topic.Publish(ctx, payload); err != nil {
		return DeliveryPendingHistory, err
	}
	return DeliveryPublished, nil
}

// StoreForHistory accepts a message another member signed and handed to this
// node out of band, as an ESP does for a member's device. The live protocol
// binds every envelope's sender to its author, so this node cannot gossip
// someone else's message; it stores it instead, and other members fetch it
// from this node's history like any message they missed live.
//
// The message is held to both standards a receiver applies: the live one
// (the author is a member now and signed these bytes) and the historical one
// (the author was a member at the roster position the message cites), so no
// member catching up from here can be handed a message it would refuse.
func (g *LiveGroup) StoreForHistory(ctx context.Context, message entmoot.Message) (DeliveryState, error) {
	if message.GroupID != g.cfg.GroupID {
		return "", errors.New("libp2p: store group mismatch")
	}
	local, err := hostBinding(g.cfg.Host)
	if err != nil {
		return "", err
	}
	if !g.cfg.Group.IsMemberID(local.MemberID) {
		return "", fmt.Errorf("%w: local node %s cannot keep history for the group", entmoot.ErrNotMember, local.MemberID.String())
	}
	if binding, err := BindingFromPublicKey(message.Author.EntmootPubKey); err == nil && binding.PeerID == g.cfg.Host.ID() {
		return "", errors.New("libp2p: a message this host authored is published live")
	}
	now := g.now()
	if err := VerifyLiveMessage(g.cfg.Group, message, now); err != nil {
		return "", err
	}
	if err := VerifyHistoricalMessage(g.cfg.Group, message, now); err != nil {
		return "", err
	}
	inserted, err := g.authorizeAndStore(ctx, message)
	if err != nil {
		return "", err
	}
	if !inserted {
		return DeliveryAlreadyStored, nil
	}
	return DeliveryPendingHistory, nil
}

// authorizeAndStore applies group policy to a verified message, stores it,
// and reports a first insertion to OnIngest the way a received message is.
// A message already held is reported before policy runs, so resubmitting
// one, whether a client retry or someone replaying it, never spends its
// author's rate budget.
func (g *LiveGroup) authorizeAndStore(ctx context.Context, message entmoot.Message) (bool, error) {
	// Deferred first: a deferred message leaves that set only after its Put
	// returns, so checking the store second cannot miss one committing in
	// between.
	if g.Deferred(message.ID) {
		return false, nil
	}
	held, err := g.cfg.Store.Has(ctx, g.cfg.GroupID, message.ID)
	if err != nil {
		return false, err
	}
	if held {
		return false, nil
	}
	if g.cfg.Authorize != nil {
		if err := g.cfg.Authorize(message); err != nil {
			return false, err
		}
	}
	inserted, err := g.cfg.Store.Put(ctx, g.cfg.GroupID, message)
	if err != nil {
		return false, err
	}
	if inserted && g.cfg.OnIngest != nil {
		g.cfg.OnIngest(message)
	}
	return inserted, nil
}

func (g *LiveGroup) Close() error {
	var closeErr error
	g.closeOnce.Do(func() {
		g.router.groupsMu.Lock()
		if g.router.groups[g.cfg.GroupID] == g {
			delete(g.router.groups, g.cfg.GroupID)
		}
		g.router.groupsMu.Unlock()
		g.cancel()
		g.subscription.Cancel()
		closeErr = g.topic.Close()
		_ = g.router.pubsub.UnregisterTopicValidator(g.topicName)
		g.router.filter.remove(g.topicName)
		<-g.done
		// Store what the last window accepted before the caller closes the
		// store.
		g.deferredMu.Lock()
		g.closed = true
		if g.flushTimer != nil {
			g.flushTimer.Stop()
			g.flushTimer = nil
		}
		g.flushLocked()
		g.deferredMu.Unlock()
		g.flushes.Wait()
		if g.ownedRouter != nil {
			_ = g.ownedRouter.Close()
		}
	})
	return closeErr
}

type memberSubscriptionFilter struct {
	mu     sync.RWMutex
	host   host.Host
	groups map[string]*membership.Group
	// announced notes the subscriptions peers announced; see announced_subs.go.
	announced *announcedSubs
}

func (f *memberSubscriptionFilter) add(topic string, group *membership.Group) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, exists := f.groups[topic]; exists {
		return false
	}
	f.groups[topic] = group
	return true
}

func (f *memberSubscriptionFilter) remove(topic string) {
	f.mu.Lock()
	delete(f.groups, topic)
	f.mu.Unlock()
}

func (f *memberSubscriptionFilter) group(topic string) (*membership.Group, bool) {
	f.mu.RLock()
	group, ok := f.groups[topic]
	f.mu.RUnlock()
	return group, ok
}

func (f *memberSubscriptionFilter) CanSubscribe(topic string) bool {
	_, ok := f.group(topic)
	return ok
}

func (f *memberSubscriptionFilter) peerAllowed(remote peer.ID, topic string) bool {
	group, ok := f.group(topic)
	return ok && peerIsMember(f.host, group, remote)
}

// knowsMember reports whether remote is a member of any group this node has.
func (f *memberSubscriptionFilter) knowsMember(remote peer.ID) bool {
	f.mu.RLock()
	groups := slices.Collect(maps.Values(f.groups))
	f.mu.RUnlock()
	return slices.ContainsFunc(groups, func(group *membership.Group) bool { return peerIsMember(f.host, group, remote) })
}

func (f *memberSubscriptionFilter) FilterIncomingSubscriptions(remote peer.ID, subscriptions []*pubsubpb.RPC_SubOpts) ([]*pubsubpb.RPC_SubOpts, error) {
	filtered := make([]*pubsubpb.RPC_SubOpts, 0, len(subscriptions))
	for _, subscription := range subscriptions {
		topic := subscription.GetTopicid()
		allowed := f.peerAllowed(remote, topic)
		if allowed {
			filtered = append(filtered, subscription)
		}
		switch {
		case !subscription.GetSubscribe():
			f.announced.forget(remote, topic)
		case f.CanSubscribe(topic):
			// a group the node does not have yet is caught when it adds it
			f.announced.note(remote, topic, announcedSub{missing: !allowed})
		}
	}
	return filtered, nil
}

func peerIsMember(h host.Host, group *membership.Group, peerID peer.ID) bool {
	binding, err := PeerBinding(h, peerID)
	return err == nil && group.IsMemberID(binding.MemberID)
}

func hostBinding(h host.Host) (Binding, error) {
	publicKey := h.Peerstore().PubKey(h.ID())
	if publicKey == nil {
		var err error
		publicKey, err = h.ID().ExtractPublicKey()
		if err != nil {
			return Binding{}, err
		}
	}
	raw, err := publicKey.Raw()
	if err != nil {
		return Binding{}, err
	}
	return BindingFromPublicKey(raw)
}
