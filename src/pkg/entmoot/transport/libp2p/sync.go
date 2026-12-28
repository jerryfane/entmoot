package libp2ptransport

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/peerstore"
	"github.com/libp2p/go-libp2p/core/protocol"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/membership"
	"entmoot/pkg/entmoot/merkle"
	"entmoot/pkg/entmoot/store"
	"entmoot/pkg/entmoot/topic"
)

const (
	maxSyncRequestBytes = 8 << 10
	// maxHistoryRequestBytes fits a "recent" request with the patterns a feed
	// accepts.
	maxHistoryRequestBytes = maxFeedRequestBytes
	maxHistoryListBytes    = 128 << 10
	maxHistoryBodyBytes    = 384 << 10
	maxSyncPageItems       = 1024
	maxHistoryBodyItems    = 64
	// A "recent" history answer holds defaultRecentItems unless the request
	// asks for up to maxRecentItems.
	defaultRecentItems = 64
	maxRecentItems     = 256
	// historyStreamDeadline bounds one /entmoot/history/2 exchange.
	historyStreamDeadline = 30 * time.Second
	// recentQueryTimeout bounds the store's work for one "recent" request,
	// well inside historyStreamDeadline.
	recentQueryTimeout = historyStreamDeadline / 3
	// historyBodyPageReserve leaves room for the response envelope fields that
	// grow as bodies are added, so a fitted page never trips the encoder cap.
	historyBodyPageReserve    = 8 << 10
	maxPeerRecordResponse     = 256 << 10
	maxPeerRecordsPerResponse = 128
	syncSnapshotLifetime      = 30 * time.Second
	maxPeerSnapshots          = 4
	maxGlobalSnapshots        = 32
)

type SyncErrorCode string

const (
	SyncMalformed           SyncErrorCode = "malformed"
	SyncUnauthorized        SyncErrorCode = "unauthorized"
	SyncSnapshotExpired     SyncErrorCode = "snapshot_expired"
	SyncCoverageUnavailable SyncErrorCode = "coverage_unavailable"
	SyncResourceExhausted   SyncErrorCode = "resource_exhausted"
	SyncInternal            SyncErrorCode = "internal"
	// SyncNotMember says the caller is not a member because this group removed
	// it, and the answer carries the signed record that says so. It is
	// distinct from SyncUnauthorized, which says only "not for you": a caller
	// that has been removed can stop trying, and one that has merely lost a
	// race cannot.
	SyncNotMember SyncErrorCode = "not_member"
)

type HistorySyncRequest struct {
	Version             uint8                `json:"version"`
	RequestID           string               `json:"request_id"`
	GroupID             entmoot.GroupID      `json:"group_id"`
	Capability          *BootstrapCapability `json:"capability,omitempty"`
	Mode                string               `json:"mode"`
	SnapshotToken       string               `json:"snapshot_token,omitempty"`
	Generation          uint64               `json:"generation,omitempty"`
	CoverageFloorMS     int64                `json:"coverage_floor_ms,omitempty"`
	CoverageCeilMS      int64                `json:"coverage_ceiling_ms,omitempty"`
	AfterTimestampMS    int64                `json:"after_timestamp_ms,omitempty"`
	AfterAuthorMemberID entmoot.MemberID     `json:"after_author_member_id,omitempty"`
	AfterID             *entmoot.MessageID   `json:"after_message_id,omitempty"`
	IDs                 []entmoot.MessageID  `json:"ids,omitempty"`
	Limit               int                  `json:"limit,omitempty"`
	// Topics are the patterns of a "recent" request.
	Topics []string `json:"topics,omitempty"`
}
type LegacyHistoryProof struct {
	MessageID entmoot.MessageID `json:"message_id"`
	Proof     merkle.Proof      `json:"proof"`
}

type HistorySyncResponse struct {
	Version            uint8                `json:"version"`
	RequestID          string               `json:"request_id"`
	GroupID            entmoot.GroupID      `json:"group_id"`
	IDs                []entmoot.MessageID  `json:"ids,omitempty"`
	Messages           []entmoot.Message    `json:"messages,omitempty"`
	Missing            []entmoot.MessageID  `json:"missing,omitempty"`
	LegacyProofs       []LegacyHistoryProof `json:"legacy_proofs,omitempty"`
	SnapshotToken      string               `json:"snapshot_token,omitempty"`
	Generation         uint64               `json:"generation,omitempty"`
	NextTimestampMS    int64                `json:"next_timestamp_ms,omitempty"`
	NextAuthorMemberID entmoot.MemberID     `json:"next_author_member_id,omitempty"`
	NextID             *entmoot.MessageID   `json:"next_message_id,omitempty"`
	HasMore            bool                 `json:"has_more,omitempty"`
	SnapshotChanged    bool                 `json:"snapshot_changed,omitempty"`
	CoverageFloorMS    int64                `json:"coverage_floor_ms,omitempty"`
	CoverageCeilMS     int64                `json:"coverage_ceiling_ms,omitempty"`
	Error              SyncErrorCode        `json:"error,omitempty"`
}

type PeerRecordRequest struct {
	Version uint8           `json:"version"`
	GroupID entmoot.GroupID `json:"group_id"`
}

// PeerRecordResponse carries marshalled libp2p record.Envelope bytes, each
// signed by the member it describes, so a third member can forward them
// without any additional signing authority.
type PeerRecordResponse struct {
	Version uint8         `json:"version"`
	Records [][]byte      `json:"records,omitempty"`
	Error   SyncErrorCode `json:"error,omitempty"`
}

// syncSnapshot is a held history cursor. Membership answers carry no
// snapshot, so history is the only kind there is.
type syncSnapshot struct {
	peerID     peer.ID
	groupID    entmoot.GroupID
	expires    time.Time
	generation uint64
}

// SyncServer serves bounded authenticated membership and history pages.
type SyncServer struct {
	Host  host.Host
	Group func(entmoot.GroupID) (*membership.Group, bool)
	// Unready reports whether Group may not find a group this node has, because
	// the node is starting or stopping. Optional.
	Unready       func() bool
	Store         store.MessageStore
	LegacyHistory func(entmoot.GroupID) (*merkle.Tree, bool)
	// PeerRecords supplies the group's verified record cache. Without it the
	// server can still serve its own address, but it forwards nothing.
	PeerRecords func(entmoot.GroupID) (*PeerRecordCache, bool)
	Now         func() time.Time

	// MembershipGossip forwards a record this node accepted from a peer, so a
	// join reaches members the joiner never contacted. Optional: without it a
	// pushed record still lands here, it just travels no further.
	MembershipGossip func(entmoot.GroupID, membership.Record)

	// membershipLimit replaces maxMembershipResponse in tests.
	membershipLimit int

	snapshotMu sync.Mutex
	snapshots  map[string]syncSnapshot
}

func (s *SyncServer) Install() error {
	if s == nil || s.Host == nil || s.Group == nil || s.Store == nil {
		return errors.New("libp2p: complete sync server is required")
	}
	s.snapshots = make(map[string]syncSnapshot)
	s.Host.SetStreamHandler(MembershipProtocol, s.handleMembership)
	s.Host.SetStreamHandler(MembershipPushProtocol, s.handleMembershipPush)
	s.Host.SetStreamHandler(HistoryProtocol, s.handleHistory)
	s.Host.SetStreamHandler(PeerRecordProtocol, s.handlePeerRecords)
	return nil
}

// errGroupsUnready refuses a request for a group this node may have but cannot
// look up now.
var errGroupsUnready = errors.New("libp2p: this node's groups are not available now")

// lookUpGroup finds the group a request names. unready, which may be nil, is
// asked on both sides of the lookup: the node may finish starting, or begin to
// stop, in between.
func lookUpGroup[T any](groupID entmoot.GroupID, lookup func(entmoot.GroupID) (T, bool), unready func() bool) (T, error) {
	before := unready != nil && unready()
	group, ok := lookup(groupID)
	if ok {
		return group, nil
	}
	if before || unready != nil && unready() {
		return group, errGroupsUnready
	}
	return group, errors.New("unknown group")
}

// refusalCode is what a caller is told that authorize refused. A browser that
// reads SyncUnauthorized takes it that it was removed, and stops for good, so a
// node that cannot look the group up now must not say that.
func refusalCode(err error) SyncErrorCode {
	if errors.Is(err, errGroupsUnready) {
		return SyncInternal
	}
	return SyncUnauthorized
}

// handlePeerRecords serves this node's own signed peer record plus the verified
// records it holds for other members. Membership is the only credential: a
// bootstrap capability cannot open this protocol, so a joining peer learns
// no member addresses here.
func (s *SyncServer) handlePeerRecords(stream network.Stream) {
	defer stream.Close()
	_ = stream.SetDeadline(time.Now().Add(10 * time.Second))
	var request PeerRecordRequest
	if err := decodeJSONLimit(stream, maxSyncRequestBytes, &request); err != nil || request.Version != 1 {
		s.writePeerRecords(stream, PeerRecordResponse{Version: 1, Error: SyncMalformed})
		return
	}
	if err := s.authorize(stream, request.GroupID, nil, PeerRecordProtocol); err != nil {
		s.writePeerRecords(stream, PeerRecordResponse{Version: 1, Error: refusalCode(err)})
		return
	}
	if _, ok := s.Group(request.GroupID); !ok {
		// authorize found it: the node is stopping, or just left the group.
		s.writePeerRecords(stream, PeerRecordResponse{Version: 1, Error: SyncInternal})
		return
	}
	remote := stream.Conn().RemotePeer()
	response := PeerRecordResponse{Version: 1}
	if certified, ok := peerstore.GetCertifiedAddrBook(s.Host.Peerstore()); ok {
		if envelope := certified.GetPeerRecord(s.Host.ID()); envelope != nil {
			if payload, err := envelope.Marshal(); err == nil {
				response.Records = append(response.Records, payload)
			}
		}
	}
	if s.PeerRecords != nil {
		if cache, ok := s.PeerRecords(request.GroupID); ok {
			for _, payload := range cache.Snapshot(remote) {
				if len(response.Records) >= maxPeerRecordsPerResponse {
					break
				}
				response.Records = append(response.Records, payload)
			}
		}
	}
	s.writePeerRecords(stream, response)
}

func (s *SyncServer) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

func (s *SyncServer) authorize(stream network.Stream, groupID entmoot.GroupID, capability *entmoot.BootstrapCapability, requested protocol.ID) error {
	group, err := lookUpGroup(groupID, s.Group, s.Unready)
	if err != nil {
		return err
	}
	remote := stream.Conn().RemotePeer()
	if peerIsMember(s.Host, group, remote) {
		return nil
	}
	if capability == nil {
		return ErrBootstrapDenied
	}
	// A joiner reads with an invite, and an invite names the checkpoint its
	// issuer held. Accepting any checkpoint this node knows lets a joiner
	// finish while the group moves on underneath it; accepting one we never
	// held would let a holder point at a fabricated group.
	if capability.GroupID != groupID || !group.HasCheckpoint(capability.RosterHead) {
		return ErrBootstrapDenied
	}
	founder := group.Founder()
	if !equalMemberID(founder.MemberID, capability.Founder.MemberID) ||
		!bytes.Equal(founder.EntmootPubKey, capability.Founder.EntmootPubKey) {
		return ErrBootstrapDenied
	}
	// The signature verifies against the authority the capability names, which
	// its holder chooses, so that authority must be able to administer the
	// group right now: the founder always, a delegated admin only while it is
	// still an unbanned member. Without this, anyone could name the real founder as
	// the anchor, name itself as issuer, self-sign, and read membership and history
	// before membership.
	if err := AuthorizedIssuer(group, capability.SigningAuthority()); err != nil {
		return err
	}
	allowedServer := false
	for _, allowed := range capability.AllowedPeerIDs {
		if allowed == s.Host.ID().String() {
			allowedServer = true
			break
		}
	}
	if !allowedServer {
		return ErrBootstrapDenied
	}
	// Being named is not enough: this node must ALSO be able to serve the
	// group right now. An invite is minted against the membership of the
	// moment and then lives for its whole TTL, so a node removed or banned
	// afterwards would otherwise remain a working admission channel for every
	// invite that named it. The issuer itself is exempt because its authority
	// was just checked above, and a founder may issue while not being a
	// member.
	if err := s.servingAuthority(group, capability); err != nil {
		return err
	}
	if err := VerifyBootstrapCapability(*capability, remote, s.now()); err != nil {
		return err
	}
	// Whether the invite still admits anybody is a question about group state,
	// so it is answered from the checkpoint and records this node holds. Every
	// node therefore gives the same answer without being told.
	return group.CheckInvite(*capability, s.now().UnixMilli())
}

// servingAuthority reports whether this node may serve a pre-membership read
// for capability. A current, unbanned member may; so may the capability's own
// signing authority, whose right to administer the group was checked before
// this and which need not be a member when it is the founder.
//
// The comparison is on peer ids because that is what this node knows about
// itself: a member's peer id and its member id come from the same Ed25519
// key, so membership is what makes a peer id serveable.
func (s *SyncServer) servingAuthority(group *membership.Group, capability *entmoot.BootstrapCapability) error {
	self := s.Host.ID()
	for _, memberID := range group.MemberIDs() {
		info, ok := group.MemberInfoByID(memberID)
		if !ok || len(info.EntmootPubKey) == 0 {
			continue
		}
		binding, err := BindingFromPublicKey(info.EntmootPubKey)
		if err != nil || binding.PeerID != self {
			continue
		}
		if group.IsBanned(memberID) {
			return fmt.Errorf("%w: this node is banned from the group", ErrBootstrapDenied)
		}
		return nil
	}
	// Not a member. The issuer is still allowed: AuthorizedIssuer has just
	// established that it may administer the group, and a founder may issue
	// after removing itself.
	if authority := capability.SigningAuthority(); len(authority.EntmootPubKey) > 0 {
		if binding, err := BindingFromPublicKey(authority.EntmootPubKey); err == nil && binding.PeerID == self {
			return nil
		}
	}
	return fmt.Errorf("%w: this node is no longer a member of the group", ErrBootstrapDenied)
}

func (s *SyncServer) handleHistory(stream network.Stream) {
	defer stream.Close()
	_ = stream.SetDeadline(time.Now().Add(historyStreamDeadline))
	var request HistorySyncRequest
	if err := decodeJSONLimit(stream, maxHistoryRequestBytes, &request); err != nil {
		s.writeHistory(stream, HistorySyncResponse{Version: 2, Error: SyncMalformed}, maxHistoryListBytes)
		return
	}
	response := HistorySyncResponse{Version: 2, RequestID: request.RequestID, GroupID: request.GroupID, CoverageCeilMS: request.CoverageCeilMS}
	if request.Version != 2 || request.RequestID == "" {
		response.Error = SyncMalformed
		s.writeHistory(stream, response, maxHistoryListBytes)
		return
	}
	if err := s.authorize(stream, request.GroupID, request.Capability, HistoryProtocol); err != nil {
		response.Error = refusalCode(err)
		s.writeHistory(stream, response, maxHistoryListBytes)
		return
	}
	switch request.Mode {
	case "list":
		s.handleHistoryList(stream, request, response)
	case "bodies":
		s.handleHistoryBodies(stream, request, response)
	case "recent":
		s.handleHistoryRecent(stream, request, response)
	default:
		response.Error = SyncMalformed
		s.writeHistory(stream, response, maxHistoryListBytes)
	}
}

func (s *SyncServer) handleHistoryList(stream network.Stream, request HistorySyncRequest, response HistorySyncResponse) {
	var cursor *store.RangeCursor
	if request.AfterID != nil {
		cursor = &store.RangeCursor{TimestampMS: request.AfterTimestampMS, AuthorMemberID: request.AfterAuthorMemberID, ID: *request.AfterID}
	}
	limit := boundedLimit(request.Limit, 256, maxSyncPageItems)
	var page store.MessageIDPage
	var err error
	if request.CoverageCeilMS != 0 {
		if request.CoverageCeilMS <= request.CoverageFloorMS {
			response.Error = SyncMalformed
			s.writeHistory(stream, response, maxHistoryListBytes)
			return
		}
		windowed, ok := s.Store.(store.WindowedPagedMessageIDStore)
		if !ok {
			response.Error = SyncCoverageUnavailable
			s.writeHistory(stream, response, maxHistoryListBytes)
			return
		}
		page, err = windowed.MessageIDsPageWindow(context.Background(), request.GroupID, request.CoverageFloorMS, request.CoverageCeilMS, cursor, request.Generation, limit)
	} else {
		paged, ok := s.Store.(store.PagedMessageIDStore)
		if !ok {
			response.Error = SyncInternal
			s.writeHistory(stream, response, maxHistoryListBytes)
			return
		}
		page, err = paged.MessageIDsPage(context.Background(), request.GroupID, request.CoverageFloorMS, cursor, request.Generation, limit)
	}
	if err != nil {
		response.Error = SyncInternal
		s.writeHistory(stream, response, maxHistoryListBytes)
		return
	}
	_, token, snapshotErr := s.historySnapshot(stream.Conn().RemotePeer(), request, page.Generation)
	if snapshotErr != "" {
		response.Error = snapshotErr
		s.writeHistory(stream, response, maxHistoryListBytes)
		return
	}
	response.IDs = page.IDs
	response.Generation = page.Generation
	response.SnapshotToken = token
	response.HasMore = page.HasMore
	response.SnapshotChanged = page.SnapshotChanged
	response.CoverageFloorMS = page.CoverageFloorMS
	if page.Next != nil {
		response.NextTimestampMS = page.Next.TimestampMS
		response.NextAuthorMemberID = page.Next.AuthorMemberID
		next := page.Next.ID
		response.NextID = &next
	}
	if page.SnapshotChanged {
		response.Error = SyncSnapshotExpired
	}
	if !page.HasMore || page.SnapshotChanged {
		s.releaseSnapshot(token)
	}
	s.writeHistory(stream, response, maxHistoryListBytes)
}

// handleHistoryBodies serves as many requested bodies as fit the response cap
// and reports truncation through HasMore. Refusing the whole page instead would
// stall a keeper forever: the client cannot know a smaller batch is needed, and
// large messages early in a page would block every later message.
func (s *SyncServer) handleHistoryBodies(stream network.Stream, request HistorySyncRequest, response HistorySyncResponse) {
	if len(request.IDs) == 0 || len(request.IDs) > maxHistoryBodyItems {
		response.Error = SyncResourceExhausted
		s.writeHistory(stream, response, maxHistoryBodyBytes)
		return
	}
	budget := maxHistoryBodyBytes - encodedJSONSize(response) - historyBodyPageReserve
	// Bodies go out as the bytes the store holds: decoding each one only to
	// encode it again was most of the cost of serving history.
	bodies, err := s.Store.GetEncoded(context.Background(), request.GroupID, request.IDs)
	if err != nil {
		response.Error = SyncInternal
		s.writeHistory(stream, response, maxHistoryBodyBytes)
		return
	}
	var messages []json.RawMessage
	for index, id := range request.IDs {
		body, ok := bodies[id]
		if !ok {
			response.Missing = append(response.Missing, id)
			continue
		}
		var head struct {
			Version uint8 `json:"version"`
		}
		if err := json.Unmarshal(body, &head); err != nil {
			response.Error = SyncInternal
			s.writeHistory(stream, response, maxHistoryBodyBytes)
			return
		}
		var legacyProof *LegacyHistoryProof
		if head.Version == 0 {
			if s.LegacyHistory == nil {
				response.Error = SyncInternal
				s.writeHistory(stream, response, maxHistoryBodyBytes)
				return
			}
			tree, ok := s.LegacyHistory(request.GroupID)
			if !ok || tree == nil {
				response.Error = SyncInternal
				s.writeHistory(stream, response, maxHistoryBodyBytes)
				return
			}
			proof, proofErr := tree.Proof(id)
			if proofErr != nil {
				response.Error = SyncInternal
				s.writeHistory(stream, response, maxHistoryBodyBytes)
				return
			}
			legacyProof = &LegacyHistoryProof{MessageID: id, Proof: proof}
		}
		cost := len(body)
		if legacyProof != nil {
			cost += encodedJSONSize(*legacyProof)
		}
		if cost > budget {
			if index == 0 && len(messages) == 0 {
				// A single body cannot fit the page cap. Truncating would make
				// no progress, so say so instead of serving an empty page.
				response.Error = SyncResourceExhausted
				s.writeHistory(stream, response, maxHistoryBodyBytes)
				return
			}
			response.HasMore = true
			break
		}
		budget -= cost
		if legacyProof != nil {
			response.LegacyProofs = append(response.LegacyProofs, *legacyProof)
		}
		messages = append(messages, body)
	}
	s.writeHistoryAnswer(stream, historyBodiesAnswer{HistorySyncResponse: response, Messages: messages}, response, maxHistoryBodyBytes)
}

// handleHistoryRecent answers the newest messages with a topic matching one
// of request.Topics, oldest first: request.Limit of them, default
// defaultRecentItems, at most maxRecentItems. A client that follows part of
// a group over the feed protocol fills a gap with it after connecting.
// HasMore says older matches may exist that the answer does not hold: the
// page cap cut them, or the patterns matched so much that the store stopped
// at the group's newest messages. Version-0 messages are left out: they need
// a legacy proof and predate live topics.
func (s *SyncServer) handleHistoryRecent(stream network.Stream, request HistorySyncRequest, response HistorySyncResponse) {
	patterns, err := topicPatterns(request.Topics)
	if err != nil {
		response.Error = SyncMalformed
		s.writeHistory(stream, response, maxHistoryBodyBytes)
		return
	}
	matching, ok := s.Store.(store.TopicMatchStore)
	if !ok {
		response.Error = SyncInternal
		s.writeHistory(stream, response, maxHistoryBodyBytes)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), recentQueryTimeout)
	defer cancel()
	bodies, cut, err := matching.LatestEncodedMatching(ctx, request.GroupID, patterns, boundedLimit(request.Limit, defaultRecentItems, maxRecentItems))
	if err != nil {
		response.Error = SyncInternal
		s.writeHistory(stream, response, maxHistoryBodyBytes)
		return
	}
	response.HasMore = cut
	budget := maxHistoryBodyBytes - encodedJSONSize(response) - historyBodyPageReserve
	messages := make([]json.RawMessage, 0, len(bodies))
	for _, body := range bodies {
		var head struct {
			Version uint8 `json:"version"`
		}
		if err := json.Unmarshal(body, &head); err != nil {
			response.Error = SyncInternal
			s.writeHistory(stream, response, maxHistoryBodyBytes)
			return
		}
		if head.Version == 0 {
			continue
		}
		if len(body) > budget {
			response.HasMore = true
			break
		}
		budget -= len(body)
		messages = append(messages, body)
	}
	slices.Reverse(messages)
	s.writeHistoryAnswer(stream, historyBodiesAnswer{HistorySyncResponse: response, Messages: messages}, response, maxHistoryBodyBytes)
}

// topicPatterns compiles the patterns of a recent request or a feed: one to
// MaxFeedTopics, each a valid pattern of at most MaxMessageTopicBytes.
func topicPatterns(patterns []string) (*topic.Set, error) {
	if len(patterns) == 0 || len(patterns) > MaxFeedTopics {
		return nil, fmt.Errorf("libp2p: %d topic patterns, want 1 to %d", len(patterns), MaxFeedTopics)
	}
	for _, pattern := range patterns {
		if len(pattern) > MaxMessageTopicBytes {
			return nil, fmt.Errorf("libp2p: topic pattern of %d bytes", len(pattern))
		}
	}
	return topic.NewSet(patterns)
}

// historyBodiesAnswer is a body page on the wire: a HistorySyncResponse whose
// messages are already encoded. Its Messages field shadows the embedded one,
// so clients decode it as a HistorySyncResponse.
type historyBodiesAnswer struct {
	HistorySyncResponse
	Messages []json.RawMessage `json:"messages,omitempty"`
}

func boundedLimit(value, fallback, maximum int) int {
	if value <= 0 {
		return fallback
	}
	if value > maximum {
		return maximum
	}
	return value
}

func (s *SyncServer) historySnapshot(peerID peer.ID, request HistorySyncRequest, generation uint64) (syncSnapshot, string, SyncErrorCode) {
	return s.snapshot(peerID, request.GroupID, request.SnapshotToken, generation)
}

func (s *SyncServer) snapshot(peerID peer.ID, groupID entmoot.GroupID, token string, generation uint64) (syncSnapshot, string, SyncErrorCode) {
	now := s.now()
	s.snapshotMu.Lock()
	defer s.snapshotMu.Unlock()
	for key, value := range s.snapshots {
		if !value.expires.After(now) {
			delete(s.snapshots, key)
		}
	}
	if token != "" {
		value, ok := s.snapshots[token]
		if !ok || value.peerID != peerID || value.groupID != groupID || !value.expires.After(now) {
			return syncSnapshot{}, "", SyncSnapshotExpired
		}
		if value.generation != generation {
			delete(s.snapshots, token)
			return syncSnapshot{}, "", SyncSnapshotExpired
		}
		return value, token, ""
	}
	peerCount := 0
	for _, value := range s.snapshots {
		if value.peerID == peerID {
			peerCount++
		}
	}
	if peerCount >= maxPeerSnapshots || len(s.snapshots) >= maxGlobalSnapshots {
		return syncSnapshot{}, "", SyncResourceExhausted
	}
	var random [24]byte
	if _, err := rand.Read(random[:]); err != nil {
		return syncSnapshot{}, "", SyncInternal
	}
	token = base64.RawURLEncoding.EncodeToString(random[:])
	value := syncSnapshot{peerID: peerID, groupID: groupID, expires: now.Add(syncSnapshotLifetime), generation: generation}
	s.snapshots[token] = value
	return value, token, ""
}

// Retire terminal tokens before writing the response so the next request can
// immediately reuse the slot. Retrying a retired token requires a fresh sync.
func (s *SyncServer) releaseSnapshot(token string) {
	s.snapshotMu.Lock()
	defer s.snapshotMu.Unlock()
	delete(s.snapshots, token)
}

func (s *SyncServer) writePeerRecords(stream network.Stream, response PeerRecordResponse) {
	err := encodeJSONLimit(stream, response, maxPeerRecordResponse)
	if errors.Is(err, errAnswerTooLarge) {
		err = encodeJSONLimit(stream, PeerRecordResponse{Version: 1, Error: SyncResourceExhausted}, maxPeerRecordResponse)
	}
	resetOnWriteError(stream, err)
}

func (s *SyncServer) writeHistory(stream network.Stream, response HistorySyncResponse, limit int) {
	s.writeHistoryAnswer(stream, response, response, limit)
}

// writeHistoryAnswer writes answer, the wire form of response. If it is over
// limit, it answers resource-exhausted for response's request instead.
func (s *SyncServer) writeHistoryAnswer(stream network.Stream, answer any, response HistorySyncResponse, limit int) {
	err := encodeJSONLimit(stream, answer, limit)
	if errors.Is(err, errAnswerTooLarge) {
		err = encodeJSONLimit(stream, HistorySyncResponse{Version: 2, RequestID: response.RequestID, GroupID: response.GroupID, Error: SyncResourceExhausted}, maxHistoryListBytes)
	}
	resetOnWriteError(stream, err)
}

// resetOnWriteError resets a stream whose answer could not be written. A write
// that fails - typically the handler's deadline passing mid-answer under load -
// may already have sent part of the frame; closing the stream would then end
// it cleanly after a truncated JSON value, which a caller reads as a corrupt
// answer instead of a failed one.
func resetOnWriteError(stream network.Stream, err error) {
	if err != nil {
		_ = stream.Reset()
	}
}

func decodeJSONLimit(reader io.Reader, limit int64, value any) error {
	limited := &io.LimitedReader{R: reader, N: limit + 1}
	decoder := json.NewDecoder(limited)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return errors.New("multiple JSON values")
		}
		return err
	}
	if limited.N <= 0 {
		return errors.New("frame exceeds limit")
	}
	return nil
}

// errAnswerTooLarge means a JSON frame exceeded its size limit before anything
// was written; only then may a smaller fallback answer follow.
var errAnswerTooLarge = errors.New("encoded frame exceeds its limit")

// encodeJSONLimit writes value as one JSON line if it encodes to at most
// limit bytes. HTML characters are not escaped: stored message bodies are
// sent as they are and sized by their length, which escaping would grow.
func encodeJSONLimit(writer io.Writer, value any, limit int) error {
	var payload bytes.Buffer
	encoder := json.NewEncoder(&payload)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return err
	}
	if size := payload.Len() - 1; size > limit {
		return fmt.Errorf("%w: %d bytes, limit %d", errAnswerTooLarge, size, limit)
	}
	_, err := writer.Write(payload.Bytes())
	return err
}
