package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"math/rand/v2"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	multiaddr "github.com/multiformats/go-multiaddr"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/conversion"
	"entmoot/pkg/entmoot/esphttp"
	"entmoot/pkg/entmoot/keystore"
	"entmoot/pkg/entmoot/membership"
	"entmoot/pkg/entmoot/merkle"
	entpolicy "entmoot/pkg/entmoot/policy"
	"entmoot/pkg/entmoot/profile"
	"entmoot/pkg/entmoot/ratelimit"
	"entmoot/pkg/entmoot/signing"
	"entmoot/pkg/entmoot/store"
	libp2ptransport "entmoot/pkg/entmoot/transport/libp2p"
)

// maxProfileLifetimeMS bounds how long one published name stays current
// without being republished. The author's own expiry is honoured when it is
// shorter; a longer or missing one is clamped to this, so a single message
// cannot keep a name alive indefinitely.
const maxProfileLifetime = 90 * 24 * time.Hour

// maxProfileLifetimeMS is the same bound in the unit the records carry.
const maxProfileLifetimeMS = int64(maxProfileLifetime / time.Millisecond)

var (
	errLocalGroupNotMember        = errors.New("local identity is not a current group member")
	errLocalGroupIdentityMismatch = errors.New("local identity does not match group roster member")
)

type groupRuntimeConfig struct {
	Identity *keystore.Identity
	DataDir  string
	Store    *store.SQLite
	Notify   *notifyingStore
	Host     host.Host
	Binding  libp2ptransport.Binding
	Logger   *slog.Logger
	// Profiles records member display names observed from the group. Optional:
	// a runtime without it simply does not learn names.
	Profiles esphttp.StateStore
	// Mode and ControlledRelays mirror the host's connectivity profile so
	// forwarded member addresses are filtered exactly as dial hints are.
	Mode             libp2ptransport.ConnectivityMode
	ControlledRelays []peer.AddrInfo
	// LiveCommitWindow is LiveConfig.CommitWindow for every group.
	LiveCommitWindow time.Duration
}

type groupRuntime struct {
	identity         *keystore.Identity
	dataDir          string
	store            *store.SQLite
	notify           *notifyingStore
	host             host.Host
	binding          libp2ptransport.Binding
	logger           *slog.Logger
	mode             libp2ptransport.ConnectivityMode
	controlledRelays []peer.AddrInfo
	liveCommitWindow time.Duration
	policyStore      *entpolicy.FileStore
	invites          *libp2ptransport.InviteLedger
	liveRouter       *libp2ptransport.LiveRouter
	policyEnforcers  map[entmoot.GroupID]*groupPolicyEnforcer
	profiles         esphttp.StateStore
	// pullTimeout bounds one member's pull and roundTimeout a membership
	// round's pulls together (membershipPullTimeout and
	// membershipRoundTimeout; shortened by tests).
	pullTimeout  time.Duration
	roundTimeout time.Duration
	// closedMemberWait is the constant of that name, shortened by tests.
	closedMemberWait time.Duration

	mu       sync.RWMutex
	sessions map[entmoot.GroupID]*groupSession
	joining  map[entmoot.GroupID]chan struct{}
	// loaded is whether the groups this node has at its start are added.
	loaded bool
	closed bool
}

type groupSession struct {
	groupID entmoot.GroupID
	group   *membership.Group
	live    *libp2ptransport.LiveGroup
	// messages is the store live writes to.
	messages      store.MessageStore
	legacyHistory *merkle.Tree
	cancel        context.CancelFunc
	catchup       sync.Mutex
	windows       windowState
	history       libp2ptransport.HistorySyncState
	// unknownHeads is the count the most recent history catch-up skipped for
	// want of a roster checkpoint, kept so status output can show the gap.
	unknownHeads atomic.Int64
	peerRecords  *libp2ptransport.PeerRecordCache
	seal         sealState
	cadence      cadenceState
	// pullOffset is where the next membership round starts in its list of
	// members: the first member the previous round ran out of time before
	// asking, so every member is asked within a few rounds however many hang.
	pullOffset atomic.Int64
	// peerTurn is where the next membership round starts among the members it
	// has no connection to (see membershipPeersUpTo).
	peerTurn atomic.Int64
	// reconciler wakes reconcileMembership, the session's worker that brings
	// held messages and issued invites in line with the group's membership.
	reconciler *membershipReconciler
	// publishing is held by publish.
	publishing sync.Mutex
}

// maxOrderLead is how far past the present a message may be dated to follow
// this node's previous one. A previous message further ahead than that was
// dated by a clock since corrected, and following it would bring new messages
// close to the date other nodes refuse.
const maxOrderLead = 5 * time.Second

// messageTime dates a message this node writes at nowMS citing head: not
// before its own join (see Group.AuthorTime), and after its previous message
// among held, unless that one is more than maxOrderLead ahead. Messages of one
// date have no order, and two with the same content are one message, so no date
// is used twice. A join dated so far ahead that nodes would refuse the message
// does not hold the node back.
func (s *groupSession) messageTime(author entmoot.MemberID, head entmoot.RosterEntryID, nowMS int64, held []entmoot.Message) int64 {
	limit := nowMS + libp2ptransport.MaxMessageFutureSkew.Milliseconds()
	joined := s.group.AuthorTime(author, head, nowMS)
	if joined >= limit {
		slog.Warn("this node's clock is too far behind its join: members that catch up will refuse this message",
			slog.String("group_id", s.groupID.String()), slog.Int64("behind_ms", joined-nowMS))
	}
	date := nowMS
	if joined < limit {
		date = max(date, joined)
	}
	latest := min(date+maxOrderLead.Milliseconds(), limit-1)
	used := make(map[int64]struct{})
	for _, message := range held {
		if message.Timestamp < date || messageAuthorMemberID(message) != author {
			continue
		}
		used[message.Timestamp] = struct{}{}
		if message.Timestamp < latest {
			date = message.Timestamp + 1
		}
	}
	for {
		if _, taken := used[date]; !taken {
			return date
		}
		date++
	}
}

// publish cites, dates and signs a message this node writes, stores it and
// sends it to the group. One at a time, so that each is dated with the one
// before it in the store.
func (s *groupSession) publish(ctx context.Context, signer signing.Signer, msg entmoot.Message) (entmoot.Message, error) {
	s.publishing.Lock()
	defer s.publishing.Unlock()
	head := s.group.Canonical().ID
	msg.RosterHead = &head
	existing, err := s.messages.Range(ctx, s.groupID, 0, 0)
	if err != nil {
		return entmoot.Message{}, fmt.Errorf("read messages: %w", err)
	}
	// Parent selection mirrors v0's cmdPublish: include up to 3 of
	// the most-recent messages we have.
	for _, e := range existing[max(0, len(existing)-3):] {
		msg.Parents = append(msg.Parents, e.ID)
	}
	msg.Timestamp = s.messageTime(messageAuthorMemberID(msg), head, time.Now().UnixMilli(), existing)
	msg, err = signing.SignMessage(ctx, signer, msg)
	if err != nil {
		return entmoot.Message{}, fmt.Errorf("sign message: %w", err)
	}
	if _, err := s.live.Publish(ctx, msg); err != nil {
		return entmoot.Message{}, fmt.Errorf("publish: %w", err)
	}
	return msg, nil
}

// windowState is what fillWindows and signWindows remember.
type windowState struct {
	// asked is when each window was last asked for, and failed when a peer
	// last gave no proper answer. groupSession.catchup guards them.
	asked  map[entmoot.RosterEntryID]time.Time
	failed map[peer.ID]time.Time
	// lacking is the windows this node signed the checkpoint of and no longer
	// has all records of. signing guards it.
	signing sync.Mutex
	lacking map[entmoot.RosterEntryID]struct{}
}

// sealState is the sealer's progress on sealing authority changes (see
// sealAuthorityChanges). Maintenance rounds can overlap, so it is locked.
type sealState struct {
	mu sync.Mutex
	// waiting lists the authority changes this node has seen and not sealed,
	// oldest first. Each entry is the newest change due when a round first
	// found it, with its own wait: a change that arrives while an older one
	// is held back waits its full time, not what is left of the older one's.
	waiting []waitingSeal
	// last is when this node last sealed, for minSealInterval.
	last time.Time
}

// waitingSeal is one authority change waiting to be sealed.
type waitingSeal struct {
	// through is the change's timestamp; a seal through it covers every
	// change dated no later.
	through int64
	// since is when a round first found it, and rounds counts the rounds
	// since then that reached another member: past sealDeadline and
	// sealDeadlineRounds it is sealed whether or not a round synced, once
	// every member this node can address is in pulled.
	since  time.Time
	rounds int
	// pulled holds the members asked since then, whatever they answered: a
	// seal forced on a view that never asked a member could leave out the
	// records only that member holds.
	pulled map[peer.ID]struct{}
}

// cadenceState is what signCheckpointIfDue knows of the members a checkpoint
// waits for. Maintenance rounds can overlap, so it is locked.
type cadenceState struct {
	mu sync.Mutex
	// opened is when this session started. Until checkpointSettle later the
	// node cannot know which members serve membership.
	opened time.Time
	// served is when this node last pulled everything from a member. A browser
	// client serves no membership, so only nodes are in it.
	served map[entmoot.MemberID]time.Time
	// dueSince is when a round first found the checkpoint due and held it back,
	// and waitsFor the members that did not answer since and were not pulled
	// from after that.
	dueSince time.Time
	waitsFor []peer.ID
	// warned is whether the log says already that this checkpoint waits.
	warned bool
}

func (s *sealState) isArmed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.waiting) > 0
}

// sealRound is what one membership round tells the sealer.
type sealRound struct {
	// reached is true when the round got through to at least one other
	// member - an answer of any kind, or a connection it then failed on - or
	// when there is no other member. Only such rounds count towards a seal's
	// deadline: a founder that cannot reach anybody may be the one that is
	// cut off, and must not seal its own view over records the others hold.
	reached bool
	// synced is true when the round pulled everything from every member it
	// got through to.
	synced bool
	// lagging names the members the round could not pull everything from.
	lagging []string
	// addressable lists every member the round could have asked, and pulled
	// the ones it did ask, whatever they answered.
	addressable []peer.ID
	pulled      []peer.ID
}

type groupPolicyEnforcer struct {
	mu          sync.Mutex
	policy      entpolicy.Policy
	initialized bool
	limiter     *ratelimit.Limiter
}

func newGroupRuntime(cfg groupRuntimeConfig) (*groupRuntime, error) {
	if cfg.Identity == nil || cfg.Store == nil || cfg.Notify == nil || cfg.Host == nil {
		return nil, errors.New("group runtime: identity, store, notifying store, and libp2p host are required")
	}
	if cfg.Binding.PeerID != cfg.Host.ID() {
		return nil, errors.New("group runtime: host identity binding mismatch")
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	invites, err := libp2ptransport.OpenInviteLedger(cfg.DataDir)
	if err != nil {
		return nil, err
	}
	policyStore, err := entpolicy.OpenFileStore(cfg.DataDir)
	if err != nil {
		_ = invites.Close()
		return nil, err
	}
	r := &groupRuntime{
		identity:         cfg.Identity,
		dataDir:          cfg.DataDir,
		store:            cfg.Store,
		notify:           cfg.Notify,
		host:             cfg.Host,
		binding:          cfg.Binding,
		logger:           cfg.Logger,
		mode:             cfg.Mode,
		controlledRelays: cfg.ControlledRelays,
		liveCommitWindow: cfg.LiveCommitWindow,
		policyStore:      policyStore,
		profiles:         cfg.Profiles,
		invites:          invites,
		sessions:         make(map[entmoot.GroupID]*groupSession),
		pullTimeout:      membershipPullTimeout,
		roundTimeout:     membershipRoundTimeout,
		closedMemberWait: closedMemberWait,
		joining:          make(map[entmoot.GroupID]chan struct{}),
		policyEnforcers:  make(map[entmoot.GroupID]*groupPolicyEnforcer),
	}
	r.liveRouter, err = libp2ptransport.NewLiveRouter(context.Background(), cfg.Host, r.unready)
	if err != nil {
		_ = invites.Close()
		return nil, err
	}
	syncServer := &libp2ptransport.SyncServer{
		Host:             cfg.Host,
		Group:            r.groupFor,
		Unready:          r.unready,
		Store:            cfg.Notify,
		LegacyHistory:    r.legacyHistoryForGroup,
		PeerRecords:      r.peerRecordsForGroup,
		MembershipGossip: r.gossipMembershipRecord,
	}
	if err := syncServer.Install(); err != nil {
		_ = invites.Close()
		_ = r.liveRouter.Close()
		return nil, err
	}
	return r, nil
}

func (r *groupRuntime) Start(ctx context.Context) error {
	go logGossipStats(ctx, r.logger, r.liveRouter, time.Minute)
	<-ctx.Done()
	return ctx.Err()
}

func (r *groupRuntime) groupFor(groupID entmoot.GroupID) (*membership.Group, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	session, ok := r.sessions[groupID]
	if !ok {
		return nil, false
	}
	return session.group, true
}

// unready reports whether groupFor may miss a group this node has: until
// markLoaded, and once the runtime closes.
func (r *groupRuntime) unready() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return !r.loaded || r.closed
}

// markLoaded says that the groups this node has at its start are added.
func (r *groupRuntime) markLoaded() {
	r.mu.Lock()
	r.loaded = true
	r.mu.Unlock()
}

// gossipMembershipRecord forwards a record this node accepted from a peer to
// the group's other reachable members. One hop each is enough: every receiver
// forwards in turn, so a join reaches members the joiner never contacted,
// without the joiner holding addresses for any of them.
func (r *groupRuntime) gossipMembershipRecord(groupID entmoot.GroupID, record membership.Record) {
	session, ok := r.Get(groupID)
	if !ok {
		return
	}
	peers := r.membershipPeers(session)
	if len(peers) == 0 {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		for _, remote := range peers {
			if err := libp2ptransport.PushMembershipRecord(ctx, r.host, remote, groupID, record, nil); err != nil {
				r.logger.Debug("membership gossip",
					slog.String("group_id", groupID.String()),
					slog.String("peer_id", remote.ID.String()),
					slog.String("err", err.Error()))
			}
		}
	}()
}

func (r *groupRuntime) peerRecordsForGroup(groupID entmoot.GroupID) (*libp2ptransport.PeerRecordCache, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	session, ok := r.sessions[groupID]
	if !ok {
		return nil, false
	}
	return session.peerRecords, true
}

// relayHints renders this node's controlled relays as full multiaddrs, so an
// invite can hand them to a joiner that has no other way to find a relay.
// relayHints returns the relay set an invite may carry, already bounded in
// count and bytes. The bound lives HERE, at the producer, because it used to
// live at each mint site and one of them could then be reverted without any
// test noticing — the capability-size estimate depends on this bound holding,
// so the bound must not be something a call site can forget.
func (r *groupRuntime) relayHints() []string {
	out := make([]string, 0, len(r.controlledRelays))
	for _, relay := range r.controlledRelays {
		suffix := multiaddr.StringCast("/p2p/" + relay.ID.String())
		for _, address := range relay.Addrs {
			out = append(out, address.Encapsulate(suffix).String())
			if len(out) == libp2ptransport.MaxCapabilityRelays {
				return boundInviteRelays(out)
			}
		}
	}
	return boundInviteRelays(out)
}

func (r *groupRuntime) AddLocalGroup(ctx context.Context, groupID entmoot.GroupID) (*groupSession, bool, error) {
	r.mu.Lock()
	if session, ok := r.sessions[groupID]; ok {
		r.mu.Unlock()
		return session, false, nil
	}
	if wait, ok := r.joining[groupID]; ok {
		r.mu.Unlock()
		select {
		case <-wait:
			return r.AddLocalGroup(ctx, groupID)
		case <-ctx.Done():
			return nil, false, ctx.Err()
		}
	}
	wait := make(chan struct{})
	r.joining[groupID] = wait
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		delete(r.joining, groupID)
		close(wait)
		r.mu.Unlock()
	}()

	group, err := membership.Open(r.dataDir, groupID)
	if err != nil {
		return nil, false, err
	}
	if err := group.ClaimWriter(); err != nil {
		_ = group.Close()
		return nil, false, err
	}
	group.SetLogger(r.logger)
	reconciler := newMembershipReconciler()
	group.SetChangeHook(reconciler.signal)
	if err := r.validateLocalMembership(group); err != nil {
		_ = group.Close()
		return nil, false, err
	}
	var legacyEntries []entmoot.RosterEntry
	if legacy := group.Legacy(); legacy != nil {
		legacyEntries = legacy.Entries()
	}
	legacyHistory, err := conversion.LoadLegacyHistoryTree(groupDirPath(r.dataDir, groupID), groupID, legacyEntries)
	if err != nil {
		_ = group.Close()
		return nil, false, fmt.Errorf("load legacy history commitment: %w", err)
	}
	if err := r.reconcilePolicyFromHistory(ctx, groupID, group, legacyHistory); err != nil {
		_ = group.Close()
		return nil, false, fmt.Errorf("reconcile founder policy: %w", err)
	}
	policyMessages := &policyMessageStore{MessageStore: r.notify, group: group, policies: r.policyStore}
	sessionCtx, cancel := context.WithCancel(context.Background())
	live, err := r.liveRouter.AddGroup(sessionCtx, libp2ptransport.LiveConfig{
		Host: r.host, GroupID: groupID, Group: group, Store: policyMessages,
		CommitWindow: r.liveCommitWindow,
		Authorize:    r.authorizeLive(group, groupID),
		// A profile arrives as an ordinary message, so validation has already
		// established the author is a current member and the signature holds.
		// OnIngest fires for locally published messages too, so a node records
		// its own name by the same path as everyone else's.
		OnIngest: func(message entmoot.Message) {
			r.observeMemberProfile(sessionCtx, groupID, message)
		},
	})
	if err != nil {
		cancel()
		_ = group.Close()
		return nil, false, err
	}
	session := &groupSession{
		groupID: groupID, group: group, live: live, messages: policyMessages, legacyHistory: legacyHistory, cancel: cancel,
		peerRecords: libp2ptransport.NewPeerRecordCache(), reconciler: reconciler,
		cadence: cadenceState{opened: time.Now()},
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		_ = live.Close()
		cancel()
		_ = group.Close()
		return nil, false, errors.New("group runtime is closed")
	}
	r.sessions[groupID] = session
	r.mu.Unlock()
	go r.reconcileMembership(session)
	go r.maintainGroup(sessionCtx, session)
	return session, true, nil
}

func (r *groupRuntime) AddCapability(ctx context.Context, capability entmoot.BootstrapCapability) (*groupSession, bool, error) {
	if err := libp2ptransport.VerifyBootstrapCapability(capability, r.host.ID(), time.Now()); err != nil {
		return nil, false, err
	}
	if !capability.IsOpenInvite() &&
		(capability.TargetMemberID != r.binding.MemberID || capability.TargetPeerID != r.binding.PeerID.String() || !bytes.Equal(capability.TargetPublicKey, r.identity.PublicKey)) {
		return nil, false, errors.New("bootstrap capability is for a different local identity")
	}
	// The open group holds its writer lock, so the join would report another
	// writer instead of the group that is already here.
	if _, ok := r.Get(capability.GroupID); ok {
		return nil, false, fmt.Errorf("%w: group %s", membership.ErrExists, capability.GroupID.String())
	}
	var lastErr error
	var candidates []peer.AddrInfo
	for _, raw := range capability.AllowedMultiaddrs {
		address, err := multiaddr.NewMultiaddr(raw)
		if err != nil {
			lastErr = err
			continue
		}
		info, err := peer.AddrInfoFromP2pAddr(address)
		if err != nil {
			lastErr = err
			continue
		}
		if !stringMember(capability.AllowedPeerIDs, info.ID.String()) {
			lastErr = errors.New("bootstrap address peer is not authorized by capability")
			continue
		}
		candidates = append(candidates, *info)
	}
	if len(candidates) == 0 {
		if lastErr == nil {
			lastErr = errors.New("bootstrap capability contains no usable address")
		}
		return nil, false, lastErr
	}
	applicant := entmoot.NodeInfo{
		EntmootPubKey: append([]byte(nil), r.identity.PublicKey...),
		MemberID:      &r.binding.MemberID,
		PeerID:        r.binding.PeerID.String(),
	}
	// The join is this node's own signed record: the peer applies it under
	// the same rules, so nothing here depends on the peer being willing to
	// write on our behalf. Every address gets its turn before a stalled one is
	// dialled again, so one stalled address cannot spend the whole budget.
	group, info, err := libp2ptransport.JoinGroupVia(ctx, r.host, candidates, r.dataDir, r.identity, capability, applicant)
	if err != nil {
		return nil, false, err
	}
	if err := group.Close(); err != nil {
		return nil, false, err
	}
	if err := persistGroupPeer(r.dataDir, capability.GroupID, info); err != nil {
		return nil, false, err
	}
	session, added, err := r.AddLocalGroup(ctx, capability.GroupID)
	if err != nil {
		return nil, false, err
	}
	// The join happens before the joining host owns its GossipSub topic.
	// Reconnect after topic setup so both peers exchange subscriptions
	// against the membership each now holds.
	if err := libp2ptransport.Redial(ctx, r.host, info); err != nil {
		return nil, false, fmt.Errorf("reconnect joined group peer: %w", err)
	}
	return session, added, nil
}

func stringMember(values []string, wanted string) bool {
	for _, value := range values {
		if value == wanted {
			return true
		}
	}
	return false
}

func (r *groupRuntime) validateLocalMembership(group *membership.Group) error {
	if group.IsMemberID(r.binding.MemberID) {
		info, ok := group.MemberInfoByID(r.binding.MemberID)
		if ok && bytes.Equal(info.EntmootPubKey, r.identity.PublicKey) {
			return nil
		}
		return errLocalGroupIdentityMismatch
	}
	return errLocalGroupNotMember
}

func (r *groupRuntime) groupPolicy(ctx context.Context, groupID entmoot.GroupID) (*entpolicy.Policy, error) {
	if r.policyStore == nil {
		return nil, nil
	}
	policy, ok, err := r.policyStore.Get(ctx, groupID)
	if err != nil || !ok {
		return nil, err
	}
	return &policy, nil
}

// deferredAwareStore treats a message a live commit window holds as stored,
// so catch-up neither fetches it again nor charges its author's rate budget
// a second time (#310).
type deferredAwareStore struct {
	store.MessageStore
	live *libp2ptransport.LiveGroup
}

func (s deferredAwareStore) Has(ctx context.Context, groupID entmoot.GroupID, id entmoot.MessageID) (bool, error) {
	if s.live != nil && s.live.Deferred(id) {
		return true, nil
	}
	return s.MessageStore.Has(ctx, groupID, id)
}

// HasTombstone is forwarded so catch-up still skips identifiers retention
// pruned; the embedded interface does not carry it.
func (s deferredAwareStore) HasTombstone(ctx context.Context, groupID entmoot.GroupID, id entmoot.MessageID) (bool, error) {
	return store.HasTombstone(ctx, s.MessageStore, groupID, id)
}

// authorizeLive is the live validator's policy check for a received message.
// Policy updates skip the size and rate limits, and the store checks their
// founder authority only when it applies them; check it here too, so the
// validator never relays an unauthorised one, as it would under a commit
// window, which relays before storing.
func (r *groupRuntime) authorizeLive(group *membership.Group, groupID entmoot.GroupID) func(entmoot.Message) error {
	return func(message entmoot.Message) error {
		if isPolicyUpdate(message) {
			if _, err := founderPolicyUpdate(group, groupID, message); err != nil {
				return err
			}
		}
		return r.enforceGroupPolicy(context.Background(), groupID, message)
	}
}

func (r *groupRuntime) enforceGroupPolicy(ctx context.Context, groupID entmoot.GroupID, message entmoot.Message) error {
	// Policy changes must remain possible even when content is rate-limited
	// or its size limit is smaller than a policy payload. The policy store
	// adapter validates founder authority and payload before storing it.
	if isPolicyUpdate(message) {
		return nil
	}
	policy, err := r.groupPolicy(ctx, groupID)
	if err != nil {
		return fmt.Errorf("group policy: %w", err)
	}
	if policy == nil {
		return nil
	}
	if int64(len(message.Content)) > policy.MaxMessageBytes {
		return fmt.Errorf("group policy: content is %d bytes, maximum is %d: %w", len(message.Content), policy.MaxMessageBytes, entmoot.ErrOversized)
	}
	limits, err := entpolicy.ContentLimits(*policy)
	if err != nil {
		return fmt.Errorf("group policy: %w", err)
	}
	memberID, err := entmoot.ResolvedMemberID(message.Author)
	if err != nil {
		return err
	}
	r.mu.Lock()
	enforcer := r.policyEnforcers[groupID]
	if enforcer == nil {
		enforcer = &groupPolicyEnforcer{}
		r.policyEnforcers[groupID] = enforcer
	}
	r.mu.Unlock()
	enforcer.mu.Lock()
	defer enforcer.mu.Unlock()
	if !enforcer.initialized || enforcer.policy != *policy {
		enforcer.policy = *policy
		enforcer.limiter = ratelimit.New(limits, nil)
		enforcer.initialized = true
	}
	return enforcer.limiter.Allow(memberID, len(message.Content))
}

func (r *groupRuntime) Get(groupID entmoot.GroupID) (*groupSession, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	session, ok := r.sessions[groupID]
	return session, ok
}

func (r *groupRuntime) RemoveGroup(groupID entmoot.GroupID) bool {
	r.mu.Lock()
	session, ok := r.sessions[groupID]
	if ok {
		delete(r.sessions, groupID)
	}
	r.mu.Unlock()
	if ok {
		session.cancel()
		_ = session.live.Close()
		session.reconciler.close()
		_ = session.group.Close()
	}
	return ok
}

func (r *groupRuntime) ActiveGroupIDs() []entmoot.GroupID {
	r.mu.RLock()
	out := make([]entmoot.GroupID, 0, len(r.sessions))
	for groupID := range r.sessions {
		out = append(out, groupID)
	}
	r.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return bytes.Compare(out[i][:], out[j][:]) < 0 })
	return out
}

func (r *groupRuntime) SingleGroup() (entmoot.GroupID, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.sessions) != 1 {
		return entmoot.GroupID{}, false
	}
	for groupID := range r.sessions {
		return groupID, true
	}

	return entmoot.GroupID{}, false
}
func (r *groupRuntime) maintainGroup(ctx context.Context, session *groupSession) {
	r.syncMembership(ctx, session)
	go r.catchUp(ctx, session)
	r.pruneGroup(ctx, session)
	membershipTicker := time.NewTicker(membershipSyncInterval)
	historyTicker := time.NewTicker(time.Minute)
	retentionTicker := time.NewTicker(time.Hour)
	topicRetentionTicker := time.NewTicker(time.Minute)
	defer membershipTicker.Stop()
	defer historyTicker.Stop()
	defer retentionTicker.Stop()
	defer topicRetentionTicker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-membershipTicker.C:
			r.syncMembership(ctx, session)
		case <-historyTicker.C:
			go r.catchUp(ctx, session)
		case <-retentionTicker.C:
			r.pruneGroup(ctx, session)
		case <-topicRetentionTicker.C:
			r.pruneTopicRetention(ctx, session)
		}
	}
}

// pruneTopicRetention deletes messages past their topic's retention (see
// `group topic-retention`). It runs every minute, since the rules are meant
// for minute-scale presence.
func (r *groupRuntime) pruneTopicRetention(ctx context.Context, session *groupSession) {
	pruned, err := r.store.PruneTopicRetention(ctx, session.groupID, time.Now())
	if err != nil {
		r.logger.Warn("topic retention prune", slog.String("group_id", session.groupID.String()), slog.String("err", err.Error()))
		return
	}
	if pruned > 0 {
		r.logger.Debug("topic retention pruned messages", slog.String("group_id", session.groupID.String()), slog.Int64("messages", pruned))
	}
}

func (r *groupRuntime) pruneGroup(ctx context.Context, session *groupSession) {
	groupPolicy, err := r.groupPolicy(ctx, session.groupID)
	if err != nil || groupPolicy == nil {
		return
	}
	cutoff := time.Now().AddDate(0, 0, -groupPolicy.RetentionDays).UnixMilli()
	pruned, err := store.PruneBeforeExceptTopics(ctx, r.store, session.groupID, cutoff, []string{entpolicy.UpdateTopic})
	if err != nil {
		r.logger.Warn("group retention prune", slog.String("group_id", session.groupID.String()), slog.String("err", err.Error()))
		return
	}
	if pruned > 0 {
		r.logger.Info("group retention pruned messages", slog.String("group_id", session.groupID.String()), slog.Int64("messages", pruned))
	}
}

const (
	// maxMembershipSyncPeers bounds how many members one membership round
	// pulls from. Membership changes are rare and a pull is idempotent, so a
	// handful of peers converges without turning every tick into a fan-out.
	maxMembershipSyncPeers = 8
	// maxRewoundSyncPeers reserves part of that fan-out for the members a
	// rewind dropped. Without a reservation a group with eight addressable
	// members never reaches them, because current members come first; with
	// the whole budget they could crowd out ordinary sync.
	maxRewoundSyncPeers = 3
	// unconnectedSyncPeers reserves part of it for members this node has no
	// connection to, however many it is connected to.
	unconnectedSyncPeers = 2
	// membershipSyncInterval is how often a session pulls membership. It is
	// slower than the old roster tick because a pull now carries a set
	// difference rather than a chain, and because a pushed record arrives
	// immediately instead of waiting for the next round.
	membershipSyncInterval = 15 * time.Second
	// membershipPullTimeout bounds one member's pull, and
	// membershipRoundTimeout how long a round keeps starting pulls (see
	// pullMembers). Members are pulled maxMembershipSyncPeers at a time, so a
	// member that hangs frees its slot after membershipPullTimeout, a round
	// lasts at most the two together however many members hang, and every
	// member is asked within a few rounds (see pullOffset). A round that ran
	// out of time before asking a member is not a synchronized round.
	membershipPullTimeout  = 10 * time.Second
	membershipRoundTimeout = 30 * time.Second
	// maxWindowsPerPass and maxWindowPeers bound how many windows one catch-up
	// asks for and how many members it asks. It asks again for a window nobody
	// had after windowRetryInterval, and asks a member that failed again after
	// windowPeerRetryInterval (see fillWindows).
	maxWindowsPerPass       = 32
	maxWindowPeers          = 3
	windowRetryInterval     = time.Hour
	windowPeerRetryInterval = 10 * time.Minute
	// maxWindowsSignedPerRound bounds how many windows a node signs in one
	// membership round: each takes tens of milliseconds in a large group.
	maxWindowsSignedPerRound = 8
	// closedMemberWait is how long before a round's start this node may have
	// closed a member's connection for the round still to wait for it (see
	// awaitedMembers): a few of the rounds in which the member dials back.
	closedMemberWait = 4 * membershipSyncInterval
	// minSealInterval bounds how often the sealer signs a checkpoint for
	// authority changes alone. Every one is founder-signed and so retained for
	// good (it is what a joiner holding no group state can anchor on), so an
	// admin revoking in a loop must not be able to make the founder sign one
	// per change.
	minSealInterval = time.Minute
	// sealDeadline and sealDeadlineRounds bound how long a seal waits for a
	// round that pulled everything from every member it reached; once a
	// change has waited both - counting only rounds that reached another
	// member - it is sealed on what this node holds. Without a bound a single
	// member could keep the seal off for ever by answering every pull as
	// incomplete or not at all, and the member with most reason to is an
	// admin keeping its own demotion unsealed while it signs backdated joins.
	sealDeadline       = 2 * time.Minute
	sealDeadlineRounds = 3
	// checkpointPeerWait bounds how long a cadence checkpoint waits for a
	// member that serves membership and that this node cannot pull from, both
	// since it last could and since the checkpoint fell due.
	checkpointPeerWait = time.Hour
	// checkpointSettle is how long after its start a session signs no cadence
	// checkpoint: the members it was connected to are still dialling back.
	checkpointSettle = 2 * time.Minute
)

// syncMembership pulls membership from reachable members. There is no backoff,
// no fork detection and no repair: a peer that serves a different set simply
// contributes what it holds, and the projection of the union is the same on
// every node that ends up holding the same records.
//
// Pulling from a peer whose state is behind ours costs one request and
// changes nothing. That is the whole reason this is short: with a set there is
// no "wrong chain" to detect, adopt or roll back.
func (r *groupRuntime) syncMembership(ctx context.Context, session *groupSession) {
	defer r.signWindows(session)
	// The backstop for anything the change hook could not wake: every
	// round, the worker makes one more pass.
	session.reconciler.signal()
	// A round that is to seal an authority change pulls from every member it
	// can address, not the usual handful: the seal makes everything dated
	// before the change stale, so it may only vouch for what all the members
	// it can reach hold. A round that is to sign a due checkpoint pulls from
	// every member known to serve membership, for the same reason.
	limit := maxMembershipSyncPeers
	if session.seal.isArmed() {
		limit = math.MaxInt
	}
	var recent []entmoot.NodeInfo
	if r.checkpointDue(session) {
		recent = r.recentServers(session, time.Now())
	}
	// Counted from the start: a slow round must not outlast the wait.
	closedSince := time.Now().Add(-r.closedMemberWait)
	peers, turn := r.membershipPeersUpTo(session, limit, recent)
	session.peerTurn.Store(int64(turn))
	if len(peers) == 0 {
		// Nobody to pull from, which is not a reason to skip the cadence: a
		// group whose only online node is the founder still accumulates the
		// records the founder signs, and still has to retire them. A seal is
		// different: it would vouch for records other members may hold, so
		// this round counts for nothing unless there is nobody else.
		alone := r.onlyLocalMember(session)
		r.sealAuthorityChanges(session, sealRound{reached: alone, synced: alone})
		r.signCheckpointIfDue(session, nil, time.Now())
		return
	}
	// Start where the previous round ran out of time, so members that hang
	// cannot keep the ones after them from ever being asked.
	start := int(session.pullOffset.Load() % int64(len(peers)))
	order := append(append(make([]peer.AddrInfo, 0, len(peers)), peers[start:]...), peers[:start]...)
	pulls, removed := r.pullMembers(ctx, session, order)
	next := 0
	for i, pull := range pulls {
		if pull.skipped {
			next = (start + i) % len(peers)
			break
		}
	}
	session.pullOffset.Store(int64(next))
	if removed != nil {
		// The peer served the signed record that removed us, and it has been
		// applied. Say so once, loudly: an operator whose node has been
		// evicted needs to read that, not a debug line about a failed pull.
		r.logger.Warn("libp2p membership: this node was removed from the group",
			slog.String("group_id", session.groupID.String()),
			slog.String("peer_id", removed.ID.String()))
		return
	}
	// full counts the members this round pulled everything from. A member
	// that answered with only part of what it holds, or that was connected
	// but failed or hung, or that the round ran out of time before asking,
	// leaves the round short. A member that could not be connected to at all
	// is treated as unreachable rather than as holding the round up, or a
	// single offline member would delay every seal; but it does not count as
	// reached either. lagging names every member that was not pulled in
	// full, for the log of a forced seal (see sealAuthorityChanges).
	full, reached, short := 0, false, false
	var lagging []string
	addressable := make([]peer.ID, 0, len(pulls))
	pulled := make([]peer.ID, 0, len(pulls))
	complete := make(map[peer.ID]struct{}, len(pulls))
	for _, pull := range pulls {
		addressable = append(addressable, pull.remote.ID)
		if !pull.skipped {
			pulled = append(pulled, pull.remote.ID)
		}
	}
	for _, pull := range pulls {
		remote := pull.remote
		switch {
		case pull.skipped:
			short = true
			lagging = append(lagging, remote.ID.String())
			continue
		case pull.full():
			full++
			reached = true
			complete[remote.ID] = struct{}{}
		case pull.err == nil || pull.connected:
			reached, short = true, true
			lagging = append(lagging, remote.ID.String())
		default:
			lagging = append(lagging, remote.ID.String())
		}
		if pull.err != nil {
			// Any refusal is information about that peer, not about the
			// group: log it and ask somebody else.
			r.logger.Debug("libp2p membership pull",
				slog.String("group_id", session.groupID.String()),
				slog.String("peer_id", remote.ID.String()),
				slog.String("err", pull.err.Error()))
		}
		if pull.checkpoints > 0 || pull.records > 0 {
			r.logger.Info("libp2p membership synchronized",
				slog.String("group_id", session.groupID.String()),
				slog.String("peer_id", remote.ID.String()),
				slog.Int("checkpoints", pull.checkpoints),
				slog.Int("records", pull.records),
				slog.Bool("complete", pull.complete))
		}
		if !pull.complete {
			// The pull paged as far as one exchange is allowed to and the
			// peer still had more. Nothing is lost: every record it did apply
			// is durable, so the next round resumes rather than restarting.
			r.logger.Info("libp2p membership pull incomplete",
				slog.String("group_id", session.groupID.String()),
				slog.String("peer_id", remote.ID.String()))
		}
	}
	for _, id := range r.awaitedMembers(session, closedSince, complete) {
		short = true
		if !slices.Contains(addressable, id) {
			lagging = append(lagging, id.String())
		}
	}
	r.sealAuthorityChanges(session, sealRound{
		reached: reached, synced: full > 0 && !short, lagging: lagging,
		addressable: addressable, pulled: pulled,
	})
	// Every round, not only when a pull brought something back: records this
	// node signed itself count towards the cadence too, so a founder admitting
	// members while nothing arrives from anybody else must still checkpoint.
	r.signCheckpointIfDue(session, pulls, time.Now())
}

// awaitedMembers lists the members that this node was connected to until it
// closed the connection itself to replace it, for a request of any kind, and
// that are not among pulled. Such a member is not an offline one: until it has
// dialled back and been pulled in full, it may hold records nobody else has.
// Members a rewind dropped count too, for the reason membershipPeersUpTo asks
// them.
func (r *groupRuntime) awaitedMembers(session *groupSession, closedSince time.Time, pulled map[peer.ID]struct{}) []peer.ID {
	closed := slices.DeleteFunc(libp2ptransport.ClosedSince(r.host, closedSince), func(id peer.ID) bool {
		_, ok := pulled[id]
		return ok
	})
	if len(closed) == 0 {
		return nil
	}
	var out []peer.ID
	for _, info := range session.group.ReachableMemberInfos() {
		if binding, err := libp2ptransport.BindingFromPublicKey(info.EntmootPubKey); err == nil && slices.Contains(closed, binding.PeerID) {
			out = append(out, binding.PeerID)
		}
	}
	return out
}

// membershipReconciler wakes a session's worker, reconcileMembership,
// whenever the group may have changed: a record or checkpoint was applied, or
// a maintenance round came round. Signals coalesce - the worker looks at the
// group as it is, not at what changed - so signal never blocks, a burst of
// records costs one pass, and the order records arrived in cannot matter.
// Nothing is done on the signalling goroutine, which may be a pull, a push,
// or a caller holding lockESPInviteRoster while it signs a revocation.
type membershipReconciler struct {
	mu        sync.Mutex
	settled   *sync.Cond
	requested uint64
	completed uint64
	closed    bool
	wake      chan struct{}
	done      chan struct{}
}

func newMembershipReconciler() *membershipReconciler {
	q := &membershipReconciler{wake: make(chan struct{}, 1), done: make(chan struct{})}
	q.settled = sync.NewCond(&q.mu)
	return q
}

// signal asks for a pass. It is a no-op on a nil or closed reconciler.
func (q *membershipReconciler) signal() {
	if q == nil {
		return
	}
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return
	}
	q.requested++
	q.mu.Unlock()
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// wait blocks until a pass has started after every signal so far, and ended.
func (q *membershipReconciler) wait() {
	q.mu.Lock()
	defer q.mu.Unlock()
	for q.completed < q.requested {
		q.settled.Wait()
	}
}

// close stops accepting signals and waits for the worker to finish the pass
// still owed, so the group is not closed under it.
func (q *membershipReconciler) close() {
	q.mu.Lock()
	q.closed = true
	q.mu.Unlock()
	select {
	case q.wake <- struct{}{}:
	default:
	}
	<-q.done
}

// reconcileMembership is the session's worker for what follows from a changed
// membership: it releases the messages held for the change, then revokes the
// invites the change ended. It runs a pass whenever one is owed, until the
// reconciler is closed and nothing is owed.
func (r *groupRuntime) reconcileMembership(session *groupSession) {
	q := session.reconciler
	defer close(q.done)
	for {
		q.mu.Lock()
		if q.completed < q.requested {
			target := q.requested
			q.mu.Unlock()
			session.live.DrainQuarantine(context.Background())
			r.reconcileIssuedInvites(session)
			q.mu.Lock()
			q.completed = target
			q.settled.Broadcast()
			q.mu.Unlock()
			continue
		}
		closed := q.closed
		q.mu.Unlock()
		if closed {
			return
		}
		<-q.wake
	}
}

// reconcileIssuedInvites revokes every capability this node issued that the
// group's current membership says should no longer admit anybody, and does
// nothing else: a pass over a group with nothing to revoke signs nothing, so
// passes may repeat freely. It looks only at the group as it stands, never at
// what just changed, so every order the same records arrive in ends with the
// same capabilities revoked.
//
//   - A removed member: for each member this node issued live capabilities to
//     that is not a member now and whose latest membership a removal or ban
//     ended (Group.RemovedAt), every such capability minted no later than that
//     removal. Re-invites issued after it are never touched, a readmitted
//     member is a member, and a member that left or rekeyed is not removed.
//     A removal signed here already revoked them first (revokeInvitesForRemoval);
//     one signed elsewhere is caught here once this node holds it - but these
//     revocations carry this node's later timestamps, so a join with such a
//     capability dated between the removal and them is accepted, as for any
//     revoked invite, until the founder seals them.
//   - A used replacement chain: every capability still unrevoked in an ESP
//     replacement chain one of whose capabilities has been used to join.
//     Every capability in a chain is made out to the same target, so once one
//     has admitted it the others are only a way back in after a removal. The
//     capability a refresh replaces is revoked when the replacement is handed
//     out, but a join with it dated before that revocation is accepted until
//     the founder seals it.
//
// It runs only where this node may revoke, and holds lockESPInviteRoster only
// while it signs.
func (r *groupRuntime) reconcileIssuedInvites(session *groupSession) {
	group := session.group
	if r.invites == nil || r.identity == nil || !group.CanAdminister(r.binding.MemberID) {
		return
	}
	// Working out what to revoke reads the group and the ledger and holds
	// neither lock; only signing the revocations does.
	removed := r.invitesOfRemovedMembers(group)
	chains := r.unusedRestOfUsedChains(group)
	if len(removed) == 0 && len(chains) == 0 {
		return
	}
	gid := session.groupID
	unlock := lockESPInviteRoster(gid)
	defer unlock()
	var nonces [][32]byte
	for _, candidate := range removed {
		// Readmitted while the pass was working: its invites stand.
		if !group.IsMemberID(candidate.target) {
			nonces = append(nonces, candidate.nonce)
		}
	}
	nonces = append(nonces, chains...)
	revoked, err := revokeIssuedInvites(r.identity, group, r.invites, nonces)
	if err != nil {
		r.logger.Warn("revoke issued invites", slog.String("group_id", gid.String()), slog.String("err", err.Error()))
	}
	if len(revoked) > 0 {
		r.logger.Info("revoked issued invites that no longer admit anybody",
			slog.String("group_id", gid.String()), slog.Int("revoked", len(revoked)))
	}
}

type removedMemberInvite struct {
	target entmoot.MemberID
	nonce  [32]byte
}

// invitesOfRemovedMembers lists the live invites this node minted to members
// that a removal has since taken out (see reconcileIssuedInvites).
//
// The cutoff is the later of the removal's own timestamp, by the remover's
// clock, and when this node learned of that removal, by its own: so an invite
// minted here before this node knew of the removal is caught even when the
// remover's clock runs behind, and a re-invite minted after it never is. The
// group notes that time as the record or checkpoint that makes the removal
// take effect is applied (membership.Removal.SeenAt), not when this worker
// gets round to it, so a busy worker cannot move it past a re-invite. Every
// pass writes the times of the removals the group noticed since the last one
// (membership.Group.TakeNoticed) to the ledger, which keeps the earliest time
// each removal was ever given - whether or not this node has any invite in
// the group, so a re-invite minted after a restart is still judged by when
// the removal arrived. A removal with no time anywhere - loaded when the
// group opened, before any pass recorded it - is judged by its own timestamp
// alone, never by the time of a pass: a pass can run after a re-invite it
// would then revoke. A ledger row from before minted_at_ms existed has only
// its issue date, set minutes early, and is also compared with the removal's
// timestamp alone.
//
// Only the targets of live invites are asked about beyond the noticed
// members, and every member only after the group was opened or its canonical
// checkpoint moved. A node with no live invite in the group asks only about
// the members it noticed - none on most passes - and leaves the full sweep to
// the first pass that has one.
func (r *groupRuntime) invitesOfRemovedMembers(group *membership.Group) []removedMemberInvite {
	gid := group.GroupID()
	live, err := r.invites.LiveTargetedInvites(gid)
	if err != nil {
		r.logger.Warn("list issued invites", slog.String("group_id", gid.String()), slog.String("err", err.Error()))
		return nil
	}
	targets := make([]entmoot.MemberID, 0, len(live))
	for _, record := range live {
		if !group.IsInviteRevoked(record.Nonce) &&
			(record.MaxUses == 0 || group.InviteUses(record.Nonce) < record.MaxUses) {
			targets = append(targets, *record.TargetMemberID)
		}
	}
	noticed, all := group.TakeNoticed()
	sweep := all && len(targets) > 0
	if all && !sweep {
		// Nothing to revoke yet: keep the sweep for the first pass that has
		// an invite, which mints start.
		group.Renotice(nil, true)
	}
	var removals map[entmoot.MemberID]membership.Removal
	switch {
	case sweep:
		removals = group.RemovedAt(nil, r.binding.MemberID)
	case len(noticed)+len(targets) > 0:
		removals = group.RemovedAt(append(noticed, targets...), r.binding.MemberID)
	}
	if len(removals) == 0 {
		return nil
	}
	learned := make(map[entmoot.RosterEntryID]int64, len(removals))
	for _, removal := range removals {
		if earlier, ok := learned[removal.Entry]; !ok || earlier == 0 || (removal.SeenAt != 0 && removal.SeenAt < earlier) {
			learned[removal.Entry] = removal.SeenAt
		}
	}
	seen, err := r.invites.RemovalsSeenAt(gid, learned)
	if err != nil {
		group.Renotice(noticed, sweep)
		r.logger.Warn("record removals", slog.String("group_id", gid.String()), slog.String("err", err.Error()))
		return nil
	}
	var out []removedMemberInvite
	for _, record := range live {
		removal, removed := removals[*record.TargetMemberID]
		if !removed || group.IsInviteRevoked(record.Nonce) ||
			(record.MaxUses > 0 && group.InviteUses(record.Nonce) >= record.MaxUses) {
			continue
		}
		cutoff, minted := removal.At, record.MintedAtMS
		if minted == 0 {
			minted = record.IssuedAtMS
		} else {
			cutoff = max(cutoff, seen[removal.Entry])
		}
		if minted <= cutoff {
			out = append(out, removedMemberInvite{target: *record.TargetMemberID, nonce: record.Nonce})
		}
	}
	return out
}

// unusedRestOfUsedChains lists the unused capabilities of every replacement
// chain one of whose capabilities has been used (see reconcileIssuedInvites).
func (r *groupRuntime) unusedRestOfUsedChains(group *membership.Group) [][32]byte {
	gid := group.GroupID()
	chains, err := r.invites.ReplacementChains(gid)
	if err != nil {
		r.logger.Warn("invite replacement chains", slog.String("group_id", gid.String()), slog.String("err", err.Error()))
		return nil
	}
	var out [][32]byte
	for _, chain := range chains {
		used := false
		var unused [][32]byte
		for _, nonce := range chain {
			if group.InviteUses(nonce) > 0 {
				used = true
			} else if !group.IsInviteRevoked(nonce) {
				unused = append(unused, nonce)
			}
		}
		if used {
			out = append(out, unused...)
		}
	}
	return out
}

// memberPull is the outcome of pulling membership from one member.
type memberPull struct {
	remote      peer.AddrInfo
	checkpoints int
	records     int
	complete    bool
	err         error
	// connected reports a connection to the member after a failed pull: it
	// was reachable, and failed or hung rather than being offline.
	connected bool
	// skipped marks a member the round ran out of time before asking.
	skipped bool
}

// full reports whether the round pulled everything the member holds.
func (p memberPull) full() bool {
	return p.err == nil && p.complete && !p.skipped
}

// pullMembers pulls from peers maxMembershipSyncPeers at a time, in the order
// given. Each pull gets pullTimeout, so a member that hangs frees its slot for
// the next; roundTimeout stops the round starting more pulls, and the members
// it did not start are marked skipped. A pull that started always runs to its
// own answer or timeout, so a member counts as asked only when it was given
// its full time, and a round lasts at most roundTimeout plus pullTimeout
// however many members hang. It stops asking once a peer shows this node was
// removed, and returns that peer.
func (r *groupRuntime) pullMembers(ctx context.Context, session *groupSession, peers []peer.AddrInfo) ([]memberPull, *peer.AddrInfo) {
	pullsCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	roundCtx, roundCancel := context.WithTimeout(pullsCtx, r.roundTimeout)
	defer roundCancel()
	pulls := make([]memberPull, len(peers))
	var removedMu sync.Mutex
	var removed *peer.AddrInfo
	slots := make(chan struct{}, maxMembershipSyncPeers)
	var wg sync.WaitGroup
	for i, remote := range peers {
		pulls[i].remote = remote
		select {
		case slots <- struct{}{}:
		case <-roundCtx.Done():
		}
		if roundCtx.Err() != nil {
			pulls[i].skipped = true
			continue
		}
		wg.Add(1)
		go func(pull *memberPull) {
			defer wg.Done()
			defer func() { <-slots }()
			pullCtx, pullCancel := context.WithTimeout(pullsCtx, r.pullTimeout)
			defer pullCancel()
			pull.checkpoints, pull.records, pull.complete, pull.err = libp2ptransport.FetchMembership(pullCtx, r.host, pull.remote, session.group, r.binding.MemberID)
			if errors.Is(pull.err, libp2ptransport.ErrRemoved) {
				removedMu.Lock()
				if removed == nil {
					removed = &pull.remote
				}
				removedMu.Unlock()
				cancel()
				return
			}
			if pull.err != nil {
				pull.connected = r.host.Network().Connectedness(pull.remote.ID) == network.Connected
			}
		}(&pulls[i])
	}
	wg.Wait()
	return pulls, removed
}

// onlyLocalMember reports whether this node is the group's only member, so
// no other node can hold a record it lacks.
func (r *groupRuntime) onlyLocalMember(session *groupSession) bool {
	for _, id := range session.group.MemberIDs() {
		if id != r.binding.MemberID {
			return false
		}
	}
	return true
}

// sealAuthorityChanges makes a revoked invite, a demoted or removed admin, or
// a closed group final against joins dated before the change (see
// membership.Group.SealDue), by signing a checkpoint dated at the change.
//
// Signing one is safe only on a view the other members agree with: the
// checkpoint makes every record dated before it stale, so a record a member
// holds and this node does not is lost for good, and that member refuses the
// checkpoint and every one after it. So:
//   - only the founder's daemon seals. Every checkpoint lists the founder and
//     the founder may always sign one, so it is always able to, and with one
//     signer no two nodes cut sibling checkpoints over different records.
//     Admins, including one that signed the change or received it first,
//     never seal; while the founder's daemon is down a change waits for it,
//     or for the cadence;
//   - it seals only changes it already held at the end of an earlier round,
//     and only once a later round has pulled everything from every member
//     it got through to (synced), which gives records dated before a change
//     a full round to reach somebody and be pulled;
//   - but a change never waits past sealDeadline and sealDeadlineRounds of
//     its own: a member that answers every pull as incomplete, or hangs,
//     cannot hold the seal off. Such a seal goes only through the newest
//     change that is overdue, so a newer one still gets its full wait, and
//     the members that lagged are logged. It also needs every member this
//     node can address to have been asked since the change was found -
//     whatever it answered - so members that hang cannot crowd out an
//     honest one and have the seal leave its records out (rounds start
//     where the last one ran out of time, so each is asked within a few);
//   - only rounds that got through to another member count towards that
//     deadline, so a founder cut off from every member - partitioned, or
//     holding no address for any of them - never seals its own view over
//     theirs, unless it is the group's only member;
//   - the checkpoint folds only what is dated up to the change, so records
//     signed since stay out of what it vouches for;
//   - one seal per minSealInterval, however many changes arrive.
//
// The cadence checkpoint is separate (see signCheckpointIfDue).
func (r *groupRuntime) sealAuthorityChanges(session *groupSession, round sealRound) {
	seal := &session.seal
	seal.mu.Lock()
	defer seal.mu.Unlock()
	founder := session.group.Founder()
	if founder.MemberID == nil || *founder.MemberID != r.binding.MemberID ||
		!bytes.Equal(founder.EntmootPubKey, r.identity.PublicKey) {
		return
	}
	now := time.Now()
	if round.reached {
		for i := range seal.waiting {
			seal.waiting[i].rounds++
		}
	}
	for i := range seal.waiting {
		for _, id := range round.pulled {
			seal.waiting[i].pulled[id] = struct{}{}
		}
	}
	if n := len(seal.waiting); n > 0 && now.Sub(seal.last) >= minSealInterval {
		var target *waitingSeal
		if round.synced {
			target = &seal.waiting[n-1]
		} else {
			for i := range seal.waiting {
				waiting := &seal.waiting[i]
				if waiting.rounds >= sealDeadlineRounds && now.Sub(waiting.since) >= sealDeadline &&
					askedAll(waiting.pulled, round.addressable) {
					target = waiting
				}
			}
		}
		if target != nil {
			checkpoint, signed, err := session.group.SealThrough(r.identity, target.through)
			switch {
			case err != nil:
				r.logger.Warn("membership seal",
					slog.String("group_id", session.groupID.String()),
					slog.String("err", err.Error()))
			case signed:
				seal.last = now
				attrs := []any{
					slog.String("group_id", session.groupID.String()),
					slog.Uint64("sequence", checkpoint.Sequence),
					slog.Int64("through", checkpoint.Timestamp),
					slog.Uint64("covered", checkpoint.Covered),
					slog.Int("members", len(checkpoint.Members)),
				}
				if round.synced {
					r.logger.Info("membership authority change sealed", attrs...)
				} else {
					// A member that lagged may hold a record dated before
					// the change that this seal now leaves out; it will
					// refuse the seal until repaired. Name it.
					r.logger.Warn("membership authority change sealed without a fully synchronized round",
						append(attrs,
							slog.Duration("waited", now.Sub(target.since)),
							slog.Any("lagging_peers", round.lagging))...)
				}
			}
		}
	}
	// Drop what a checkpoint now covers - this seal, or any other - and add
	// the newest change due if no entry reaches it yet.
	due, ok := session.group.SealDue()
	if !ok {
		seal.waiting = nil
		return
	}
	covered := session.group.Canonical().Timestamp
	kept := seal.waiting[:0]
	for _, waiting := range seal.waiting {
		if waiting.through > covered {
			kept = append(kept, waiting)
		}
	}
	seal.waiting = kept
	if n := len(seal.waiting); n == 0 || due > seal.waiting[n-1].through {
		seal.waiting = append(seal.waiting, waitingSeal{through: due, since: now, pulled: make(map[peer.ID]struct{})})
	}
}

// askedAll reports whether every member in addressable is in pulled.
func askedAll(pulled map[peer.ID]struct{}, addressable []peer.ID) bool {
	for _, id := range addressable {
		if _, ok := pulled[id]; !ok {
			return false
		}
	}
	return true
}

// signCheckpointIfDue folds pending records into a checkpoint once the group's
// cadence is reached, if this node may sign one. Any admin may: a group whose
// founder is offline still retires history.
//
// A checkpoint makes every record dated before it stale, so joins that another
// node accepted while this one was cut off from it would be lost. It therefore
// waits, for a bounded time, until one round has pulled everything from every
// node this one recently could pull from; being connected again is not enough.
// syncMembership asks all of them once a checkpoint is due. pulls is what the
// round now ending brought.
func (r *groupRuntime) signCheckpointIfDue(session *groupSession, pulls []memberPull, now time.Time) {
	full := make(map[peer.ID]bool, len(pulls))
	cadence := &session.cadence
	cadence.mu.Lock()
	for _, pull := range pulls {
		if !pull.full() {
			continue
		}
		full[pull.remote.ID] = true
		if binding, err := libp2ptransport.PeerBinding(r.host, pull.remote.ID); err == nil {
			if cadence.served == nil {
				cadence.served = make(map[entmoot.MemberID]time.Time)
			}
			cadence.served[binding.MemberID] = now
		}
	}
	maps.DeleteFunc(cadence.served, func(_ entmoot.MemberID, at time.Time) bool {
		return now.Sub(at) >= checkpointPeerWait
	})
	cadence.waitsFor = slices.DeleteFunc(cadence.waitsFor, func(id peer.ID) bool { return full[id] })
	cadence.mu.Unlock()
	due := r.checkpointDue(session)
	var missing []peer.ID
	if due {
		for _, info := range r.recentServers(session, now) {
			if binding, err := libp2ptransport.BindingFromPublicKey(info.EntmootPubKey); err == nil && !full[binding.PeerID] {
				missing = append(missing, binding.PeerID)
			}
		}
	}
	cadence.mu.Lock()
	defer cadence.mu.Unlock()
	if !due {
		cadence.dueSince, cadence.waitsFor, cadence.warned = time.Time{}, nil, false
		return
	}
	if len(missing) > 0 || now.Sub(cadence.opened) < checkpointSettle {
		for _, id := range missing {
			if !slices.Contains(cadence.waitsFor, id) {
				cadence.waitsFor = append(cadence.waitsFor, id)
			}
		}
		if cadence.dueSince.IsZero() {
			// This round started before the checkpoint was due, so it may
			// not have asked them.
			cadence.dueSince = now
			return
		}
		if len(missing) > 0 && !cadence.warned {
			cadence.warned = true
			r.logger.Warn("membership checkpoint waits for members that may hold joins and did not answer",
				slog.String("group_id", session.groupID.String()),
				slog.Any("missing_peers", missing))
		}
		if now.Sub(cadence.dueSince) < checkpointPeerWait {
			return
		}
	}
	// A node that never came back is forgotten just before the wait ends, but
	// its joins are what this checkpoint leaves out.
	without := cadence.waitsFor
	cadence.dueSince, cadence.waitsFor, cadence.warned = time.Time{}, nil, false
	checkpoint, signed, err := session.group.SignCheckpoint(r.identity, false)
	if err != nil {
		r.logger.Warn("membership checkpoint",
			slog.String("group_id", session.groupID.String()),
			slog.String("err", err.Error()))
		return
	}
	if signed {
		r.logger.Info("membership checkpoint signed",
			slog.String("group_id", session.groupID.String()),
			slog.Uint64("sequence", checkpoint.Sequence),
			slog.Uint64("covered", checkpoint.Covered),
			slog.Int("members", len(checkpoint.Members)),
			slog.Any("without_peers", without))
	}
}

// checkpointDue reports whether the group's cadence calls for a checkpoint that
// this node may sign.
func (r *groupRuntime) checkpointDue(session *groupSession) bool {
	pending := session.group.EffectivePendingCount()
	return pending > 0 && pending >= session.group.Policy().CheckpointEvery &&
		session.group.CanAdminister(r.binding.MemberID)
}

// recentServers lists the members this node pulled everything from in the last
// checkpointPeerWait. Members a rewind dropped count, for the reason
// membershipPeersUpTo asks them.
func (r *groupRuntime) recentServers(session *groupSession, now time.Time) []entmoot.NodeInfo {
	cadence := &session.cadence
	cadence.mu.Lock()
	defer cadence.mu.Unlock()
	if len(cadence.served) == 0 {
		return nil
	}
	rewound := session.group.RewoundMemberInfos()
	servers := make([]entmoot.NodeInfo, 0, len(cadence.served))
	for id, at := range cadence.served {
		if now.Sub(at) < checkpointPeerWait {
			info, ok := session.group.MemberInfoByID(id)
			if !ok {
				if i := slices.IndexFunc(rewound, func(info entmoot.NodeInfo) bool { return info.MemberID != nil && *info.MemberID == id }); i >= 0 {
					info, ok = rewound[i], true
				}
			}
			if ok {
				servers = append(servers, info)
			}
		}
	}
	// One order from round to round: pullOffset is a place in it.
	slices.SortFunc(servers, func(a, b entmoot.NodeInfo) int {
		return bytes.Compare(a.EntmootPubKey, b.EntmootPubKey)
	})
	return servers
}

// membershipPeers lists dialable members to exchange membership with, never
// this node: the founder first because it is the most likely to be reachable,
// then members it is connected to, then the others in turn.
func (r *groupRuntime) membershipPeers(session *groupSession) []peer.AddrInfo {
	peers, _ := r.membershipPeersUpTo(session, maxMembershipSyncPeers, nil)
	return peers
}

// membershipPeersUpTo is membershipPeers with the fan-out given by limit, after
// the members in first, which do not count towards it. It
// also returns the peerTurn with which the next round goes on to the members
// this one had no room for: an address outlives its member's visit, so a busy
// group has more members with an address than places, most of them gone, and a
// fixed order would never get past those.
func (r *groupRuntime) membershipPeersUpTo(session *groupSession, limit int, first []entmoot.NodeInfo) ([]peer.AddrInfo, int) {
	if limit <= math.MaxInt-len(first) {
		limit += len(first)
	}
	cached, _ := loadGroupPeers(r.dataDir, session.groupID)
	addrsFor := func(id peer.ID) []multiaddr.Multiaddr {
		if addrs := r.host.Peerstore().Addrs(id); len(addrs) > 0 {
			return addrs
		}
		for _, candidate := range cached {
			if candidate.ID == id {
				return candidate.Addrs
			}
		}
		return nil
	}
	out := make([]peer.AddrInfo, 0, min(limit, maxMembershipSyncPeers))
	seen := make(map[peer.ID]struct{}, min(limit, maxMembershipSyncPeers))
	take := func(infos []entmoot.NodeInfo, room int) (examined int) {
		for i, info := range infos {
			if room == 0 || len(out) == limit {
				return i
			}
			binding, err := libp2ptransport.BindingFromPublicKey(info.EntmootPubKey)
			if err != nil || binding.PeerID == r.host.ID() {
				continue
			}
			if _, already := seen[binding.PeerID]; already {
				continue
			}
			addrs := addrsFor(binding.PeerID)
			if len(addrs) == 0 && (r.host.Network().Connectedness(binding.PeerID) != network.Connected ||
				libp2ptransport.IdentifiedWithout(r.host, binding.PeerID, libp2ptransport.MembershipProtocol)) {
				continue
			}
			seen[binding.PeerID] = struct{}{}
			out = append(out, peer.AddrInfo{ID: binding.PeerID, Addrs: addrs})
			room--
		}
		return len(infos)
	}
	take(first, len(first))
	// The members a rewind dropped go first, and they are the reason this is
	// not simply the current projection: they hold the records that restore
	// what this node lost, and asking only the survivors can never get them
	// back. There are none in the ordinary case. They are bounded so a long
	// rewind cannot crowd out ordinary sync, and they go first so a group
	// with more addressable members than this fan-out still reaches them.
	take(session.group.RewoundMemberInfos(), maxRewoundSyncPeers)
	members := session.group.ReachableMemberInfos()
	if limit >= len(members) {
		// Everybody fits. Keep one order from round to round: pullOffset is a
		// place in it, and a seal relies on that to have asked every member.
		take(members, limit)
		return out, int(session.peerTurn.Load())
	}
	take(members[:1], 1) // the founder
	take(r.connectedMembers(session.group), max(0, limit-len(out)-unconnectedSyncPeers))
	start := int(session.peerTurn.Load() % int64(len(members)))
	examined := take(members[start:], limit)
	examined += take(members[:start], limit)
	return out, (start + examined) % len(members)
}

// connectedMembers lists the members this node is connected to that serve
// membership, or may: a browser client does not.
func (r *groupRuntime) connectedMembers(group *membership.Group) []entmoot.NodeInfo {
	var out []entmoot.NodeInfo
	for _, id := range r.host.Network().Peers() {
		if libp2ptransport.IdentifiedWithout(r.host, id, libp2ptransport.MembershipProtocol) {
			continue
		}
		binding, err := libp2ptransport.PeerBinding(r.host, id)
		if err != nil {
			continue
		}
		if info, ok := group.MemberInfoByID(binding.MemberID); ok {
			out = append(out, info)
		}
	}
	return out
}

// Addresses returns the full multiaddrs peers and invites get for this node:
// announced ones if set, else those it listens on, each ending in /p2p and with
// /certhash where a browser needs it.
func (r *groupRuntime) Addresses() []string {
	suffix := "/p2p/" + r.host.ID().String()
	held := r.host.Addrs()
	addresses := make([]string, 0, len(held))
	for _, address := range held {
		addresses = append(addresses, address.String()+suffix)
	}
	return addresses
}

// ListenAddresses returns the multiaddrs the node's sockets are bound to.
func (r *groupRuntime) ListenAddresses() []string {
	bound := r.host.Network().ListenAddresses()
	addresses := make([]string, 0, len(bound))
	for _, address := range bound {
		// The relay client's listener stands for no socket of this host.
		if text := address.String(); text != "/p2p-circuit" {
			addresses = append(addresses, text)
		}
	}
	return addresses
}

func (r *groupRuntime) Count() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.sessions)
}

func (r *groupRuntime) catchUp(ctx context.Context, session *groupSession) {
	if !session.catchup.TryLock() {
		return
	}
	defer session.catchup.Unlock()
	keepers, err := r.keepersFor(session)
	if err != nil {
		r.logger.Warn("libp2p history catch-up: load peers", slog.String("group_id", session.groupID.String()), slog.String("err", err.Error()))
		return
	}
	// Members behind NAT are only dialable at a circuit address they cannot
	// publish themselves, so collect signed records from every keeper first and
	// rebuild the set: a member whose address just arrived is synced in this
	// same pass.
	r.exchangePeerRecords(ctx, session, r.servingProtocol(keepers, libp2ptransport.PeerRecordProtocol))
	keepers, err = r.keepersFor(session)
	if err != nil {
		r.logger.Warn("libp2p history catch-up: load peers", slog.String("group_id", session.groupID.String()), slog.String("err", err.Error()))
		return
	}
	var summary libp2ptransport.SyncSummary
	var lastErr string
	policyMessages := &policyMessageStore{MessageStore: deferredAwareStore{MessageStore: r.notify, live: session.live}, group: session.group, policies: r.policyStore}
retry:
	for attempt := 0; attempt < 30; attempt++ {
		// Filter on every attempt: identify can finish for a just-connected
		// peer while this loop waits.
		serving := r.servingProtocol(keepers, libp2ptransport.HistoryProtocol)
		if len(serving) == 0 {
			if attempt == 0 {
				return
			}
			break
		}
		progress := libp2ptransport.SyncFromKeepers(ctx, r.host, session.groupID, serving, policyMessages, func(message entmoot.Message, proof *merkle.Proof) error {
			if err := libp2ptransport.VerifyHistoricalMessageWithProof(session.group, message, time.Now(), proof); err != nil {
				return err
			}
			if isPolicyUpdate(message) {
				if _, err := founderPolicyUpdate(session.group, session.groupID, message); err != nil {
					// Old daemons stored this topic without checking policy
					// authority or payloads. Skip those signed-but-ineligible
					// updates like other unauthorized history; they must not
					// block valid messages from the same keeper. Signature
					// failures above and durable store errors still fail closed.
					return fmt.Errorf("invalid historical policy update (%v): %w", err, entmoot.ErrNotMember)
				}
			}
			return r.enforceGroupPolicy(ctx, session.groupID, message)
		}, &session.history)
		summary = libp2ptransport.SummarizeKeeperProgress(progress)
		session.unknownHeads.Store(int64(summary.UnknownHeads))
		if len(progress) > 0 && progress[0].Err != nil {
			lastErr = progress[0].Err.Error()
		}
		if summary.Available > 0 || ctx.Err() != nil {
			break
		}
		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			break retry
		case <-timer.C:
		}
	}
	r.logger.Info("libp2p history catch-up",
		slog.String("group_id", session.groupID.String()),
		slog.Int("keepers", summary.Eligible),
		slog.Int("available", summary.Available),
		slog.Int("inserted", summary.Inserted),
		slog.Int("missing_bodies", summary.MissingBodies),
		slog.Int("pruned_locally", summary.PrunedLocally),
		slog.Int("unknown_heads", summary.UnknownHeads),
		slog.Int("unauthorized_authors", summary.UnauthorizedAuthors),
		slog.Int("rate_limited", summary.RateLimited),
		slog.Int("snapshot_changes", summary.SnapshotChanges),
		slog.Int("converged_hints", summary.ConvergedHints),
		slog.String("last_error", lastErr))
	// History insertion writes straight to the store, so it never passes
	// through the live OnIngest hook: a name whose only copy arrived by
	// catch-up would otherwise never be learned. Re-observing from the store
	// is safe to repeat, because ordering is by the author's issue time.
	if summary.Inserted > 0 {
		r.reconcileProfilesFromHistory(ctx, session)
	}
	r.fillWindows(ctx, session, r.servingProtocol(keepers, libp2ptransport.MembershipProtocol))
}

// fillWindows asks for the signed windows this node has not got (see
// membership.SignedWindow). It needs them to accept messages from before an
// author's first checkpoint; a node that was there at the time takes them too,
// so that a late one finds them without the node that signed. The next catch-up
// fetches the messages that were refused again. The caller holds
// session.catchup.
func (r *groupRuntime) fillWindows(ctx context.Context, session *groupSession, keepers []peer.AddrInfo) {
	now := time.Now()
	windows := &session.windows
	// The catch-up has just talked to those that are there; dialling the rest
	// again would hold it up.
	keepers = slices.DeleteFunc(keepers, func(keeper peer.AddrInfo) bool {
		failed, ok := windows.failed[keeper.ID]
		return ok && now.Sub(failed) < windowPeerRetryInterval ||
			r.host.Network().Connectedness(keeper.ID) != network.Connected
	})
	if len(keepers) == 0 {
		return
	}
	if windows.asked == nil {
		windows.asked = make(map[entmoot.RosterEntryID]time.Time)
		windows.failed = make(map[peer.ID]time.Time)
	}
	// Other members each time, so a list only few have is found.
	rand.Shuffle(len(keepers), func(i, j int) { keepers[i], keepers[j] = keepers[j], keepers[i] })
	asked, filled := 0, 0
	for _, closing := range session.group.ClosedWindows() {
		if asked == maxWindowsPerPass || len(keepers) == 0 || ctx.Err() != nil {
			break
		}
		if _, ok := session.group.SignedWindow(closing.ID); ok {
			continue
		}
		if at, ok := windows.asked[closing.ID]; ok && now.Sub(at) < windowRetryInterval {
			continue
		}
		asked++
		// The node that signed the checkpoint has it if anybody does.
		if signer, err := libp2ptransport.BindingFromPublicKey(closing.Signer.EntmootPubKey); err == nil {
			if i := slices.IndexFunc(keepers, func(keeper peer.AddrInfo) bool { return keeper.ID == signer.PeerID }); i > 0 {
				keepers[0], keepers[i] = keepers[i], keepers[0]
			}
		}
		for i := 0; i < min(len(keepers), maxWindowPeers); {
			requestCtx, cancel := context.WithTimeout(ctx, r.pullTimeout)
			ok, err := libp2ptransport.FetchWindow(requestCtx, r.host, keepers[i], session.group, closing)
			cancel()
			if err != nil {
				// Gone, older than this request, or serving junk: not worth
				// asking for the other windows either.
				r.logger.Debug("libp2p membership window",
					slog.String("group_id", session.groupID.String()),
					slog.String("peer_id", keepers[i].ID.String()),
					slog.String("err", err.Error()))
				windows.failed[keepers[i].ID] = now
				keepers = slices.Delete(keepers, i, i+1)
				continue
			}
			windows.asked[closing.ID] = now
			if ok {
				filled++
				break
			}
			i++
		}
	}
	if asked > 0 {
		r.logger.Info("libp2p membership windows requested",
			slog.String("group_id", session.groupID.String()),
			slog.Int("windows", asked),
			slog.Int("filled", filled))
	}
}

// signWindows signs the windows of the checkpoints this node signed before it
// signed windows, a few per round: a group can have a hundred of them.
func (r *groupRuntime) signWindows(session *groupSession) {
	if !session.windows.signing.TryLock() {
		return
	}
	defer session.windows.signing.Unlock()
	signed := 0
	for _, closing := range session.group.ClosedWindows() {
		if signed == maxWindowsSignedPerRound {
			break
		}
		if !bytes.Equal(closing.Signer.EntmootPubKey, r.identity.PublicKey) {
			continue
		}
		if _, ok := session.group.SignedWindow(closing.ID); ok {
			continue
		}
		if _, ok := session.windows.lacking[closing.ID]; ok {
			continue
		}
		signed++
		ok, err := session.group.SignWindow(r.identity, closing.ID)
		if err != nil {
			r.logger.Warn("libp2p membership window",
				slog.String("group_id", session.groupID.String()),
				slog.Uint64("sequence", closing.Sequence),
				slog.String("err", err.Error()))
			return
		}
		if !ok {
			if session.windows.lacking == nil {
				session.windows.lacking = make(map[entmoot.RosterEntryID]struct{})
			}
			session.windows.lacking[closing.ID] = struct{}{}
			r.logger.Warn("libp2p membership window cannot be signed: records missing or added since",
				slog.String("group_id", session.groupID.String()),
				slog.Uint64("sequence", closing.Sequence))
		}
	}
}

// keepersFor lists members with at least one known address, combining
// the persisted cache with whatever the peerstore currently holds.
func (r *groupRuntime) keepersFor(session *groupSession) ([]peer.AddrInfo, error) {
	cached, err := loadGroupPeers(r.dataDir, session.groupID)
	if err != nil {
		return nil, err
	}
	byID := make(map[peer.ID]peer.AddrInfo, len(cached))
	for _, keeper := range cached {
		byID[keeper.ID] = keeper
	}
	for _, memberID := range session.group.MemberIDs() {
		info, ok := session.group.MemberInfoByID(memberID)
		if !ok {
			continue
		}
		binding, err := libp2ptransport.BindingFromPublicKey(info.EntmootPubKey)
		if err != nil || binding.PeerID == r.host.ID() {
			continue
		}
		known := byID[binding.PeerID]
		known.ID = binding.PeerID
		known.Addrs = append(known.Addrs, r.host.Peerstore().Addrs(binding.PeerID)...)
		byID[binding.PeerID] = known
	}
	keepers := make([]peer.AddrInfo, 0, len(byID))
	for _, keeper := range byID {
		if len(keeper.Addrs) == 0 {
			// Outbound-only members can serve history over an existing
			// connection without advertising an address we could dial.
			state := r.host.Network().Connectedness(keeper.ID)
			if state != network.Connected {
				continue
			}
		}
		keepers = append(keepers, keeper)
	}
	sort.Slice(keepers, func(i, j int) bool { return keepers[i].ID.String() < keepers[j].ID.String() })
	return keepers, nil
}

// servingProtocol drops peers whose identify shows they do not serve proto.
// Browser members connect and identify without serving history or peer
// records, so dialling them only earns a multistream "na", once a second for
// the whole retry loop (#257). A peer stays eligible until identify has
// succeeded on all its current connections, and so does a disconnected one:
// identify runs again on its next connection.
func (r *groupRuntime) servingProtocol(peers []peer.AddrInfo, proto protocol.ID) []peer.AddrInfo {
	serving := make([]peer.AddrInfo, 0, len(peers))
	for _, candidate := range peers {
		if !libp2ptransport.IdentifiedWithout(r.host, candidate.ID, proto) {
			serving = append(serving, candidate)
		}
	}
	return serving
}

// exchangePeerRecords pulls the signed peer records each reachable member holds
// and installs the verified addresses, which is how a member learns the circuit
// address of a peer it has never been able to dial.
func (r *groupRuntime) exchangePeerRecords(ctx context.Context, session *groupSession, keepers []peer.AddrInfo) {
	installed := 0
	for _, keeper := range keepers {
		if ctx.Err() != nil {
			return
		}
		attempt, cancel := context.WithTimeout(ctx, 10*time.Second)
		records, err := libp2ptransport.RequestPeerRecords(attempt, r.host, keeper, session.groupID)
		cancel()
		if err != nil {
			// An unreachable or older keeper is expected; history sync reports
			// reachability for the same peer set.
			continue
		}
		installed += libp2ptransport.InstallPeerRecords(r.host, session.group, records,
			r.mode, r.controlledRelays, session.peerRecords)
	}
	if installed > 0 {
		r.logger.Info("libp2p peer records",
			slog.String("group_id", session.groupID.String()),
			slog.Int("installed", installed),
			slog.Int("forwardable", session.peerRecords.Len()))
	}
}

func (r *groupRuntime) persistKnownPeers(session *groupSession) {
	for _, memberID := range session.group.MemberIDs() {
		info, ok := session.group.MemberInfoByID(memberID)
		if !ok {
			continue
		}
		binding, err := libp2ptransport.BindingFromPublicKey(info.EntmootPubKey)
		if err != nil || binding.PeerID == r.host.ID() {
			continue
		}
		_ = persistGroupPeer(r.dataDir, session.groupID, peer.AddrInfo{
			ID: binding.PeerID, Addrs: r.host.Peerstore().Addrs(binding.PeerID),
		})
	}
}
func (r *groupRuntime) Close() {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	r.closed = true
	sessions := make([]*groupSession, 0, len(r.sessions))
	for _, session := range r.sessions {
		sessions = append(sessions, session)
	}
	r.sessions = make(map[entmoot.GroupID]*groupSession)
	r.mu.Unlock()
	for _, session := range sessions {
		r.persistKnownPeers(session)
	}
	for _, session := range sessions {
		session.cancel()
		_ = session.live.Close()
		session.reconciler.close()
		_ = session.group.Close()
	}
	_ = r.liveRouter.Close()
	_ = r.invites.Close()
	_ = r.host.Close()
}

func (r *groupRuntime) legacyHistoryForGroup(groupID entmoot.GroupID) (*merkle.Tree, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	session, ok := r.sessions[groupID]
	return session.legacyHistory, ok && session.legacyHistory != nil
}

func groupHasLocalMemberIdentity(group *membership.Group, memberID entmoot.MemberID, publicKey []byte) bool {
	info, ok := group.MemberInfoByID(memberID)
	return ok && bytes.Equal(info.EntmootPubKey, publicKey)
}

// openExistingGroup opens a group's membership if this node holds one. A group
// that exists only as a pre-checkpoint chain is reported as absent: it cannot
// be served or published to until `membership upgrade` mints checkpoint 0.
func openExistingGroup(dataDir string, groupID entmoot.GroupID) (*membership.Group, bool, error) {
	if !membership.Exists(dataDir, groupID) {
		return nil, false, nil
	}
	group, err := membership.Open(dataDir, groupID)
	if err != nil {
		return nil, false, err
	}
	return group, true, nil
}

func groupHasLocalIdentityPubKey(group *membership.Group, publicKey []byte) bool {
	memberID, err := entmoot.MemberIDFromPublicKey(publicKey)
	if err != nil {
		return false
	}
	member, ok := group.MemberInfoByID(memberID)
	return ok && bytes.Equal(member.EntmootPubKey, publicKey)
}

// memberProfileRecordFor turns a message on the reserved profile topic into
// the record it would be stored as, or reports false when the message carries
// no usable claim.
//
// It is called for every ingested message, so it must be cheap for the common
// case: the topic check runs before anything is decoded. A malformed payload
// on the reserved topic is logged once and dropped — a name is a display hint,
// so a bad one must never affect delivery of the message that carried it.
func (r *groupRuntime) memberProfileRecordFor(groupID entmoot.GroupID, message entmoot.Message) (esphttp.NodeProfileRecord, bool) {
	if !profile.HasTopic(message.Topics) || message.Author.MemberID == nil {
		return esphttp.NodeProfileRecord{}, false
	}
	parsed, err := profile.Decode(message.Content)
	if err != nil {
		if !errors.Is(err, profile.ErrNotProfile) {
			r.logger.Warn("member profile ignored",
				slog.String("group_id", groupID.String()),
				slog.String("member_id", message.Author.MemberID.String()),
				slog.String("err", err.Error()))
		}
		return esphttp.NodeProfileRecord{}, false
	}
	// Order by the author's own issue time, and refuse a profile dated further
	// ahead than the clock bound. Receipt time was the wrong answer: it does
	// stop a future-dated message pinning a name, but it makes an old message
	// arriving late — from history catch-up, or a peer re-gossiping — beat the
	// newer profile already recorded, so two nodes end up disagreeing about a
	// member's name depending on what arrived when. The author's clock ordered
	// and bounded gives both: a crafted future date is rejected outright, and
	// a replay of an old profile loses to the newer one on every node.
	if err := profile.CheckClock(parsed, time.Now()); err != nil {
		r.logger.Warn("member profile refused",
			slog.String("group_id", groupID.String()),
			slog.String("member_id", message.Author.MemberID.String()),
			slog.String("err", err.Error()))
		return esphttp.NodeProfileRecord{}, false
	}
	observedAt := parsed.IssuedAtMS
	expiresAt := parsed.ExpiresAtMS
	if parsed.DisplayName != "" {
		// Bound how long one message can keep a name alive: the expiry is the
		// author's claim too.
		maxExpiry := observedAt + maxProfileLifetimeMS
		if expiresAt <= 0 || expiresAt > maxExpiry {
			expiresAt = maxExpiry
		}
	}
	// An empty name withdraws the published one; MemberProfileRecord turns it
	// into a tombstone at the same issue time, so a profile issued earlier
	// cannot undo it.
	rec := esphttp.MemberProfileRecord(groupID, *message.Author.MemberID,
		encodeBase64(message.Author.EntmootPubKey), parsed.DisplayName, observedAt, expiresAt)
	if _, ok := esphttp.NormalizeNodeProfileHostname(rec.Hostname); !ok {
		return esphttp.NodeProfileRecord{}, false
	}
	return rec, true
}

// observeMemberProfile records a member's self-chosen display name.
func (r *groupRuntime) observeMemberProfile(ctx context.Context, groupID entmoot.GroupID, message entmoot.Message) {
	if r.profiles == nil {
		return
	}
	rec, ok := r.memberProfileRecordFor(groupID, message)
	if !ok {
		return
	}
	r.storeMemberProfile(ctx, groupID, rec)
}

// storeMemberProfile writes one claim. The store decides whether it wins.
func (r *groupRuntime) storeMemberProfile(ctx context.Context, groupID entmoot.GroupID, rec esphttp.NodeProfileRecord) {
	if r.profiles == nil {
		return
	}
	if _, _, err := r.profiles.UpsertNodeProfile(ctx, rec); err != nil {
		r.logger.Warn("member profile not recorded",
			slog.String("group_id", groupID.String()),
			slog.String("member_id", rec.MemberID.String()),
			slog.String("err", err.Error()))
	}
}

// profileReconcilePageSize and maxProfileReconcilePages bound the window one
// catch-up considers: the newest 4096 messages on the profile topic by the
// store's paging key.
//
// The bound is on messages, so a member CAN be crowded out: 4096 profile
// messages outranking another member's newest claim leave that member
// unreconciled until it republishes. Earlier shapes were far worse — 256
// messages, then 271 — but the limit is a window, not an absence of one.
//
// Nor is being crowded out a clean miss. Every claim INSIDE the window is
// ranked correctly, but the walk only writes for members it finds, so a member
// pushed entirely out of the window keeps whatever the store already holds —
// a name from live ingest that its own newer claim was meant to replace. And
// when a member's paging keys do not track its issue times — a clock step, or
// a crafted profile, which this walk cannot rule out — the boundary can fall
// between two of its claims, and the older one is then the only one read: a
// node that never saw the newer records a superseded name, or a name whose
// retraction sits just outside the window.
// Widening the window shifts that boundary without removing it; removing it
// needs an index on issue time, which the message store does not have.
const (
	profileReconcilePageSize = 256
	maxProfileReconcilePages = 16
)

// reconcileProfilesFromHistory records the names of members whose profiles
// arrived by history sync, which writes straight to the store and never runs
// the live ingest hook.
//
// It ranks every claim in the window with the store's own comparison and
// writes the winner once per member. Two earlier shapes were wrong for the
// same underlying reason — the walk cannot use the message key to decide
// anything about profiles, because the store orders records by the author's
// issue time and the two only coincide while a member's message timestamps
// track its payload. Selecting "the newest message per member" adopted
// superseded names; stopping a member as soon as any of its messages appeared
// in a page skipped a retraction that sat one page deeper with a newer issue
// time. The message key is used for exactly one thing here: paging.
func (r *groupRuntime) reconcileProfilesFromHistory(ctx context.Context, session *groupSession) {
	if r.profiles == nil {
		return
	}
	wanted := make(map[entmoot.MemberID]struct{})
	for _, memberID := range session.group.MemberIDs() {
		wanted[memberID] = struct{}{}
	}
	if len(wanted) == 0 {
		return
	}
	best := make(map[entmoot.MemberID]esphttp.NodeProfileRecord, len(wanted))
	var boundary *store.PageBoundary
	for page := 0; page < maxProfileReconcilePages; page++ {
		messages, err := r.store.LatestByTopicBefore(ctx, session.groupID, profile.Topic, profileReconcilePageSize, boundary)
		if err != nil {
			r.logger.Warn("member profiles not reconciled from history",
				slog.String("group_id", session.groupID.String()),
				slog.String("err", err.Error()))
			return
		}
		if len(messages) == 0 {
			break
		}
		for _, message := range messages {
			if message.Author.MemberID == nil {
				continue
			}
			if _, ok := wanted[*message.Author.MemberID]; !ok {
				continue
			}
			rec, ok := r.memberProfileRecordFor(session.groupID, message)
			if !ok {
				continue
			}
			held, seen := best[rec.MemberID]
			if !seen || esphttp.BetterMemberProfileRecord(rec, held) {
				best[rec.MemberID] = rec
			}
		}
		if len(messages) < profileReconcilePageSize {
			// The topic is exhausted; there is nothing older to page to.
			break
		}
		boundary = nextProfileBoundary(messages)
	}
	for _, rec := range best {
		// The store still arbitrates against whatever it already holds; this
		// only avoids one write per message in the window.
		r.storeMemberProfile(ctx, session.groupID, rec)
	}
	if len(best) < len(wanted) {
		// Not an error: the remaining members may simply never have published
		// a name. It is logged because the alternative reading — a topic so
		// busy that the window ran out before reaching them — is worth seeing.
		r.logger.Debug("member profile reconciliation found no claim for some members",
			slog.String("group_id", session.groupID.String()),
			slog.Int("members_without_profile", len(wanted)-len(best)))
	}
}

// nextProfileBoundary turns a page into the cursor for the page after it. The
// cursor must name the page's OLDEST row in the store's own order, or the next
// query skips rows (a member loses its published name) or repeats them. It is
// a named function so a test can exercise the rule the runtime actually uses
// rather than re-implement it - a test that rebuilt this literal could not see
// a wrong field in it.
func nextProfileBoundary(messages []entmoot.Message) *store.PageBoundary {
	if len(messages) == 0 {
		return nil
	}
	oldest := messages[0]
	for _, message := range messages {
		if profileMessageNewer(oldest, message) {
			oldest = message
		}
	}
	return &store.PageBoundary{
		TimestampMS:    oldest.Timestamp,
		AuthorMemberID: profileMessageAuthor(oldest),
		MessageID:      oldest.ID,
	}
}

// profileMessageNewer reports whether a outranks b under the store's paging
// key: timestamp, then author member id, then message id. It is the same
// comparison LatestByTopicBefore pages on, so the boundary it produces cannot
// skip or repeat a row.
func profileMessageNewer(a, b entmoot.Message) bool {
	if a.Timestamp != b.Timestamp {
		return a.Timestamp > b.Timestamp
	}
	left, right := profileMessageAuthor(a), profileMessageAuthor(b)
	if left != right {
		return bytes.Compare(left[:], right[:]) > 0
	}
	return bytes.Compare(a.ID[:], b.ID[:]) > 0
}

// profileMessageAuthor is the member id a page boundary needs, zero when the
// message predates member ids.
func profileMessageAuthor(message entmoot.Message) entmoot.MemberID {
	if message.Author.MemberID == nil {
		return entmoot.MemberID{}
	}
	return *message.Author.MemberID
}
