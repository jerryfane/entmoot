package libp2ptransport

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"slices"
	"syscall"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/p2p/net/swarm"
	multiaddr "github.com/multiformats/go-multiaddr"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/keystore"
	"entmoot/pkg/entmoot/membership"
)

const (
	// maxMembershipResponse is where an answer is cut into pages. A whole
	// checkpoint cannot be cut, and one of about 22,000 members no longer fits:
	// callers older than v1.5.117 stop following a group there. Newer ones ask
	// for deltas (see membership.CheckpointDelta).
	maxMembershipResponse = 4 << 20
	// maxMembershipDeltaResponse bounds an answer to a caller that asks for
	// deltas when what is left cannot be cut: a window in which very many
	// members moved, or a first checkpoint that already has very many.
	maxMembershipDeltaResponse = 16 << 20
	// maxMembershipRecords bounds the records in one answer. Records are a
	// set, so a truncated answer is still progress: the caller applies what it
	// got and asks again.
	maxMembershipRecords = 512
	// maxMembershipCheckpoints bounds checkpoints per answer. A caller far
	// behind receives them oldest-first and pages forward, because it must
	// chain each one onto the previous to check who was allowed to sign it.
	maxMembershipCheckpoints = 4
	// maxMembershipRounds bounds one pull's pages. It is a cost limit on a
	// single exchange, not on how far a node may catch up: the cursor is
	// durable in the sense that every applied record is, so the next round
	// resumes from what landed.
	maxMembershipRounds = 32
	// maxJoinRounds bounds a join's pages. A join cannot stop halfway and resume
	// later, so this only has to stop a peer that never finishes.
	maxJoinRounds = 4096
)

// MembershipSyncRequest asks a peer for the membership state this node is
// missing: newer checkpoints, and records outside them that it does not hold.
type MembershipSyncRequest struct {
	Version   uint8           `json:"version"`
	RequestID string          `json:"request_id"`
	GroupID   entmoot.GroupID `json:"group_id"`
	// Capability admits a non-member that holds an invite, so a joiner can
	// read the checkpoint it must sign itself into.
	Capability *entmoot.BootstrapCapability `json:"capability,omitempty"`
	// HaveSequence and HaveCheckpoint describe the checkpoint the caller
	// projects from. The id matters as well as the sequence: two checkpoints
	// can share a sequence, and a caller on the losing one must be told.
	HaveSequence   uint64                `json:"have_sequence,omitempty"`
	HaveCheckpoint entmoot.RosterEntryID `json:"have_checkpoint,omitempty"`
	// AfterTimestamp and AfterID are a cursor into the group's record order
	// (timestamp, then id), which is the same order on every node. The answer
	// carries records strictly after it.
	//
	// A cursor rather than a list of held ids: a list long enough to describe
	// a real backlog did not fit in the request frame, and naming only part of
	// it made the server re-serve records the caller already had, round after
	// round, without ever reaching the ones it lacked.
	AfterTimestamp int64                 `json:"after_timestamp,omitempty"`
	AfterID        entmoot.RosterEntryID `json:"after_id,omitempty"`
	Limit          int                   `json:"limit,omitempty"`
	// Window asks for a signed window instead, named by the checkpoint
	// that ends it (see membership.SignedWindow). A pointer,
	// so other requests do not carry the field: nodes before v1.5.116 refuse a
	// request with a field they do not know.
	Window *entmoot.RosterEntryID `json:"window,omitempty"`
	// Deltas asks for checkpoints as deltas. Nodes before v1.5.117 refuse it;
	// RequestMembership then asks them again without.
	Deltas bool `json:"deltas,omitempty"`
}

// MembershipSyncResponse answers with verifiable objects only: every
// checkpoint and record it carries is signed, so the caller never has to trust
// the peer that served it.
type MembershipSyncResponse struct {
	Version   uint8           `json:"version"`
	RequestID string          `json:"request_id"`
	GroupID   entmoot.GroupID `json:"group_id"`
	// Checkpoints run oldest to newest and end at the server's canonical one.
	Checkpoints []membership.Checkpoint `json:"checkpoints,omitempty"`
	// Deltas follow Checkpoints. Set only when asked for.
	Deltas    []membership.CheckpointDelta `json:"deltas,omitempty"`
	Records   []membership.Record          `json:"records,omitempty"`
	Canonical entmoot.RosterEntryID        `json:"canonical"`
	// CanonicalSequence lets a caller see how far behind it is without
	// decoding the checkpoint body.
	CanonicalSequence uint64 `json:"canonical_sequence"`
	// NextTimestamp and NextID are the cursor to continue from when a page was
	// cut short, so the next request starts where this one stopped instead of
	// walking the same prefix again.
	NextTimestamp int64                 `json:"next_timestamp,omitempty"`
	NextID        entmoot.RosterEntryID `json:"next_id,omitempty"`
	// WindowSignature covers all records of the window asked for. Set only in answers to such a request.
	WindowSignature []byte `json:"window_signature,omitempty"`
	// Complete is false when checkpoints or records were cut by a page limit.
	Complete bool          `json:"complete"`
	Error    SyncErrorCode `json:"error,omitempty"`
}

// handleMembership serves checkpoints and records. It holds no per-caller
// state: every answer is computed from what this node holds at that moment,
// which is why a caller can stop and resume at any point.
func (s *SyncServer) handleMembership(stream network.Stream) {
	defer stream.Close()
	_ = stream.SetDeadline(time.Now().Add(10 * time.Second))
	var request MembershipSyncRequest
	if err := decodeJSONLimit(stream, maxSyncRequestBytes, &request); err != nil {
		s.writeMembership(stream, MembershipSyncResponse{Version: 1, Error: SyncMalformed})
		return
	}
	response := MembershipSyncResponse{Version: 1, RequestID: request.RequestID, GroupID: request.GroupID}
	if request.Version != 1 || request.RequestID == "" {
		response.Error = SyncMalformed
		s.writeMembership(stream, response)
		return
	}
	if err := s.authorize(stream, request.GroupID, request.Capability, MembershipProtocol); err != nil {
		// A refused caller may be a member this group removed. It cannot learn
		// that anywhere else: every door is shut to it, so without this it
		// keeps dialling forever with "unauthorized" as its only clue.
		//
		// The answer carries exactly the signed record that names it, and
		// nothing about who else is in the group. That record is verifiable,
		// so it can act on it; the error code alone is not, and no node may
		// evict itself on a peer's unproven word.
		response.Error = refusalCode(err)
		if proof, found := s.removalRecordFor(stream, request.GroupID); found {
			response.Error = SyncNotMember
			response.Records = proof
		}
		s.writeMembership(stream, response)
		return
	}
	group, ok := s.Group(request.GroupID)
	if !ok { // gone since authorize found it
		response.Error = SyncInternal
		s.writeMembership(stream, response)
		return
	}
	canonical := group.Canonical()
	response.Canonical = canonical.ID
	response.CanonicalSequence = canonical.Sequence
	// Start from the caller's record cursor and only move it forward when this
	// answer carries records, so a checkpoint-only page never resets a caller
	// that continues from the last answer alone.
	response.NextTimestamp = request.AfterTimestamp
	response.NextID = request.AfterID

	response.Complete = true
	limit := boundedLimit(request.Limit, maxMembershipRecords, maxMembershipRecords)

	if request.Window != nil {
		window, _ := group.SignedWindow(*request.Window)
		response.WindowSignature = window.Signature
		appendRecordPage(request, &response, window.Records, limit)
		s.writeMembershipPage(stream, request, response)
		return
	}

	// A caller already on our canonical checkpoint needs no checkpoint at all.
	// Otherwise send the ones from its sequence forward, OLDEST FIRST: each
	// one is checked against its predecessor, so a caller far behind has to
	// walk them in order rather than being handed the newest few.
	if request.HaveCheckpoint != canonical.ID {
		var more bool
		response.Checkpoints, response.Deltas, more = group.CheckpointPage(
			request.HaveSequence, request.HaveCheckpoint, maxMembershipCheckpoints, request.Deltas)
		response.Complete = !more
	}

	// Against the CALLER's bound where we can read it, because a caller whose
	// bound is lower than ours - behind, or rewound by a branch that reaches
	// further while dated earlier - needs the records we still hold and call
	// covered, and we are the only copy it can get.
	base := canonical
	if caller, known := group.CheckpointByID(request.HaveCheckpoint); known {
		if caller.Timestamp < canonical.Timestamp {
			base = caller
		}
	} else if request.HaveSequence >= canonical.Sequence {
		// A checkpoint we do not hold, at or beyond our own sequence: that is
		// the rewound caller, on a branch of its own. Its bound is unreadable
		// here - the request carries no timestamp and a new field would be
		// refused by every current peer - so serve the whole window we hold
		// and let it refuse what its own checkpoint covers.
		//
		// The sequence test is what keeps this narrow. A joiner sends no
		// checkpoint at all, and a node far behind names one we have retired;
		// both are below our sequence and get the ordinary answer, so neither
		// pulls the retained window nor the removal records inside it.
		base = membership.Checkpoint{}
	}
	appendRecordPage(request, &response, group.PendingFor(base), limit)
	s.writeMembershipPage(stream, request, response)
}

// appendRecordPage adds the records after the caller's cursor, up to limit, and
// moves the answer's cursor to the last one.
func appendRecordPage(request MembershipSyncRequest, response *MembershipSyncResponse, records []membership.Record, limit int) {
	for _, record := range records {
		if !afterCursor(record, request.AfterTimestamp, request.AfterID) {
			continue
		}
		if len(response.Records) >= limit {
			response.Complete = false
			break
		}
		response.Records = append(response.Records, record)
		response.NextTimestamp = record.Timestamp
		response.NextID = record.ID
	}
}

// afterCursor reports whether a record sorts strictly after a cursor in the
// group's record order. Group.Pending() is already sorted that way, so a page
// plus its closing cursor walks the whole set without repeating or skipping.
func afterCursor(record membership.Record, afterTimestamp int64, afterID entmoot.RosterEntryID) bool {
	if afterTimestamp == 0 && afterID == (entmoot.RosterEntryID{}) {
		return true
	}
	return membership.RecordFollows(record, afterTimestamp, afterID)
}

// removalRecordFor finds the signed record by which this group removed the
// peer on the other end of a refused request. It is the only thing a refused
// caller is told, and it is told nothing when no such record is held: a
// checkpoint that has already folded the removal in cannot prove one identity
// is absent without disclosing every identity that is present.
func (s *SyncServer) removalRecordFor(stream network.Stream, groupID entmoot.GroupID) ([]membership.Record, bool) {
	group, ok := s.Group(groupID)
	if !ok {
		return nil, false
	}
	binding, err := PeerBinding(s.Host, stream.Conn().RemotePeer())
	if err != nil {
		return nil, false
	}
	// Ask the group which record it acted on. Anybody can sign a record
	// naming this caller, and the projection ignores the ones whose author had
	// no authority when they applied; serving one of those would tell a node
	// "you were removed" with a proof that proves nothing, and it would keep
	// asking for ever. A caller that is still a member gets nothing, because
	// then whatever it was refused for, it was not removal.
	return group.RemovalProof(binding.MemberID)
}

// shrinkMembership cuts an answer that does not fit one response to a smaller
// page the caller can continue from, and reports false when nothing is left to
// cut. Checkpoints go first: a caller holding any of them has progressed, and
// asks for the records again from the cursor it sent, which goes back to it for
// callers that only remember the last answer's.
func shrinkMembership(request MembershipSyncRequest, response *MembershipSyncResponse) bool {
	switch {
	case len(response.Checkpoints)+len(response.Deltas) > 0 && len(response.Records) > 0:
		response.Records = nil
		response.NextTimestamp = request.AfterTimestamp
		response.NextID = request.AfterID
	case len(response.Deltas) > 0 && len(response.Checkpoints)+len(response.Deltas) > 1:
		response.Deltas = response.Deltas[:len(response.Deltas)/2]
	case len(response.Checkpoints) > 1:
		response.Checkpoints = response.Checkpoints[:len(response.Checkpoints)/2]
	case len(response.Records) > 1:
		response.Records = response.Records[:len(response.Records)/2]
		last := response.Records[len(response.Records)-1]
		response.NextTimestamp = last.Timestamp
		response.NextID = last.ID
	default:
		return false
	}
	response.Complete = false
	return true
}

// writeMembershipPage writes as much of an answer as fits one response.
func (s *SyncServer) writeMembershipPage(stream network.Stream, request MembershipSyncRequest, response MembershipSyncResponse) {
	limit := maxMembershipResponse
	if s.membershipLimit > 0 {
		limit = s.membershipLimit
	}
	err := encodeJSONLimit(stream, response, limit)
	for errors.Is(err, errAnswerTooLarge) && shrinkMembership(request, &response) {
		err = encodeJSONLimit(stream, response, limit)
	}
	if errors.Is(err, errAnswerTooLarge) && request.Deltas {
		err = encodeJSONLimit(stream, response, maxMembershipDeltaResponse)
	}
	if errors.Is(err, errAnswerTooLarge) {
		// The only honest fallback is the error code itself: the bodies did
		// not fit, and a caller that hears nothing cannot tell this from a
		// dead peer.
		err = encodeJSONLimit(stream, MembershipSyncResponse{
			Version:   1,
			RequestID: response.RequestID,
			GroupID:   response.GroupID,
			Canonical: response.Canonical,
			Error:     SyncResourceExhausted,
		}, maxMembershipResponse)
	}
	resetOnWriteError(stream, err)
}

func (s *SyncServer) writeMembership(stream network.Stream, response MembershipSyncResponse) {
	resetOnWriteError(stream, encodeJSONLimit(stream, response, maxMembershipResponse))
}

// RequestMembership performs one membership exchange with a peer.
func RequestMembership(ctx context.Context, h host.Host, remote peer.AddrInfo, request MembershipSyncRequest) (MembershipSyncResponse, error) {
	var response MembershipSyncResponse
	limit := maxMembershipResponse
	if request.Deltas {
		limit = maxMembershipDeltaResponse
	}
	if err := requestResponse(ctx, h, remote, MembershipProtocol, request, maxSyncRequestBytes, &response, limit); err != nil {
		return MembershipSyncResponse{}, err
	}
	// A node that does not know the field could not read the request at all, so
	// its answer names none.
	if request.Deltas && response.Error == SyncMalformed && response.RequestID == "" {
		request.Deltas = false
		return RequestMembership(ctx, h, remote, request)
	}
	if response.Version != 1 || response.RequestID != request.RequestID || response.GroupID != request.GroupID {
		return MembershipSyncResponse{}, errors.New("libp2p: membership response does not answer the request")
	}
	if response.Error != "" {
		return response, fmt.Errorf("libp2p: membership sync: %s", response.Error)
	}
	// Rebuilding and verifying a checkpoint costs in proportion to the group,
	// not to the delta, so a small answer must not ask for much of it.
	if count := len(response.Checkpoints) + len(response.Deltas); count > maxMembershipCheckpoints {
		return MembershipSyncResponse{}, fmt.Errorf("libp2p: peer answered with %d checkpoints, more than %d", count, maxMembershipCheckpoints)
	}
	return response, nil
}

// ErrRemoved reports that the peer answered with the signed record by which
// the group removed this node. It is a settled answer, not a transient
// failure: retrying cannot change it.
var ErrRemoved = errors.New("libp2p: this node was removed from the group")

// FetchMembership pulls membership from a peer and applies what verifies into
// the local group. It pages until the peer has nothing more to give, or until
// maxMembershipRounds, and reports how many checkpoints and records were
// adopted and whether the peer still had more.
//
// self is this node's member id, needed only to tell a refusal apart from an
// eviction: a peer may serve the signed record that removed us, and only the
// resulting state — not the peer's word, and not the mere fact that a record
// was stored — decides whether this node has really been removed.
//
// Nothing here trusts the peer: the group verifies each checkpoint's signature
// and authority, and each record's signature, before it changes any state. A
// peer serving junk therefore costs bandwidth, not correctness.
func FetchMembership(ctx context.Context, h host.Host, remote peer.AddrInfo, group *membership.Group, self entmoot.MemberID) (checkpoints int, records int, complete bool, err error) {
	return fetchMembership(ctx, h, remote, group, self, nil, maxMembershipRounds, new(unplacedCheckpoints))
}

// unplacedCheckpoints remembers, over all pages of one exchange, a checkpoint
// whose predecessor was not served. A page cut between siblings leaves the
// rest of the losing branch like that, which is no fault as long as the caller
// reaches the canonical checkpoint the peer named last.
type unplacedCheckpoints struct {
	err       error
	canonical entmoot.RosterEntryID
}

func (u *unplacedCheckpoints) skip(err error) bool {
	if !errors.Is(err, membership.ErrUnknownPrevious) {
		return false
	}
	if u.err == nil {
		u.err = err
	}
	return true
}

func (u *unplacedCheckpoints) failure(group *membership.Group) error {
	if u.err == nil || group.HasCheckpoint(u.canonical) {
		return nil
	}
	return u.err
}

// followBranch reads in the branch a peer is on when it left this node's chain
// at an earlier checkpoint, given the canonical checkpoint the peer named. It
// returns how many checkpoints it adopted, the canonical checkpoint the peer
// named last, as its branch may grow meanwhile, and whether it read all of the
// branch it can use. If not, and without an error, it stopped at
// maxMembershipRounds, and the next pull goes on from there.
//
// A peer serves only sequences above the caller's, so a node that is on a
// sibling is never offered the checkpoint the others chose. This searches for
// the last checkpoint of the peer's chain that this node holds, then follows
// that chain upwards. The first checkpoint of an answer is on the peer's chain,
// so it tells whether this node holds the one before it. What an earlier pull
// read counts as held, though it is not on this node's own chain. The group
// decides between the branches as always.
//
// What the group refuses here is no fault of the pull: the peer is then on a
// branch this node must not follow. The next pull asks again.
func followBranch(ctx context.Context, h host.Host, remote peer.AddrInfo, group *membership.Group, capability *entmoot.BootstrapCapability, named membership.CheckpointRef) (adopted int, last entmoot.RosterEntryID, finished bool, err error) {
	last = named.ID
	chain := group.CanonicalChain()
	at := slices.IndexFunc(chain, func(ref membership.CheckpointRef) bool { return ref.Sequence < named.Sequence })
	if at < 0 {
		return 0, last, true, nil
	}
	// Of chain, newest first: this node does not hold the peer's checkpoint at
	// the sequence of chain[missing], and holds the one at chain[held] once
	// found. The first look is at the newest, so nothing is missing yet.
	missing, held, found := at-1, len(chain)-1, false
	have, step, following := chain[at], 1, false
	for round := range maxMembershipRounds {
		response, err := RequestMembership(ctx, h, remote, MembershipSyncRequest{
			Version:        1,
			RequestID:      fmt.Sprintf("branch-%d-%d", time.Now().UnixNano(), round),
			GroupID:        group.GroupID(),
			Capability:     capability,
			HaveSequence:   have.Sequence,
			HaveCheckpoint: have.ID,
			Limit:          1, // of records, which the pull itself asks for
			Deltas:         true,
		})
		if err != nil {
			return adopted, last, false, err
		}
		last = response.Canonical
		first, placed, known, next := true, false, false, have
		var failed error
		if err := applyCheckpoints(ctx, group, response, func(cp membership.Checkpoint, applied bool, err error) {
			if applied {
				adopted++
			}
			if first {
				first, placed, known = false, !errors.Is(err, membership.ErrUnknownPrevious), !applied && err == nil
			}
			if err == nil && cp.Sequence > next.Sequence {
				next = membership.CheckpointRef{ID: cp.ID, Sequence: cp.Sequence}
			}
			if err != nil && failed == nil && !membership.IsRefusal(err) {
				failed = err
			}
		}); err != nil {
			return adopted, last, false, err
		}
		if failed != nil {
			return adopted, last, false, failed
		}
		if first || group.HasCheckpoint(last) {
			return adopted, last, true, nil
		}
		if !following {
			if !placed {
				missing = at
			} else if known {
				// So it holds the one at the next newer sequence too.
				held, found = at-1, true
			}
			if following = placed && (!known || held <= missing); !following {
				switch {
				case missing >= held:
					return adopted, last, true, nil // no checkpoint in common
				case found:
					at = missing + 1 + (held-missing-1)/2
				default:
					at = min(at+step, held)
					step *= 2
				}
				have = chain[at]
				continue
			}
		}
		if !placed || next == have {
			return adopted, last, true, nil
		}
		have = next
	}
	return adopted, last, false, nil
}

// applyCheckpoints offers the group every checkpoint of an answer and tells
// took what became of each. Its own error is only that of an ended context.
func applyCheckpoints(ctx context.Context, group *membership.Group, response MembershipSyncResponse, took func(cp membership.Checkpoint, applied bool, err error)) error {
	for _, checkpoint := range response.Checkpoints {
		if err := ctx.Err(); err != nil {
			return err
		}
		applied, err := group.ApplyCheckpoint(checkpoint)
		took(checkpoint, applied, err)
	}
	for _, delta := range response.Deltas {
		if err := ctx.Err(); err != nil {
			return err
		}
		applied, err := group.ApplyCheckpointDelta(delta)
		took(delta.Checkpoint, applied, err)
	}
	return nil
}

// fetchMembership is FetchMembership with the invite a caller that is not a
// member yet needs on every page, not only on the first, its own page limit, and
// what the pages before these left unplaced.
func fetchMembership(ctx context.Context, h host.Host, remote peer.AddrInfo, group *membership.Group, self entmoot.MemberID, capability *entmoot.BootstrapCapability, rounds int, unplaced *unplacedCheckpoints) (checkpoints int, records int, complete bool, err error) {
	if group == nil {
		return 0, 0, false, errors.New("libp2p: membership pull requires a local group")
	}
	// A node that cannot move to the checkpoint the group's rule chooses still
	// asks: it can store records, and so learn of a removal. owed is why it
	// could not, as of the end of the pull.
	_ = group.Settle()
	var firstErr, owed error
	var cursorTimestamp int64
	var cursorID entmoot.RosterEntryID
	// judgedBy is the checkpoint this node was on when it judged the first
	// record since the cursor was last at the start.
	var judgedBy entmoot.RosterEntryID
	followed, branchRead := false, true
	var branchErr error
	// follow reads in the branch the peer is on, once per pull, makes a move
	// still owed, and reports whether this node moved since judgedBy, by this
	// pull or a parallel one. It may then have refused records that count now,
	// so it needs them again from the start.
	follow := func(response MembershipSyncResponse) (moved bool) {
		if !followed && !group.HasCheckpoint(response.Canonical) {
			followed = true
			var adopted int
			adopted, unplaced.canonical, branchRead, branchErr = followBranch(ctx, h, remote, group, capability,
				membership.CheckpointRef{ID: response.Canonical, Sequence: response.CanonicalSequence})
			checkpoints += adopted
		}
		owed = group.Settle()
		if group.Canonical().ID == judgedBy {
			return false
		}
		cursorTimestamp, cursorID = 0, entmoot.RosterEntryID{}
		return true
	}
	// finish ends the pull. While this node does not know the peer's branch, the
	// pull is not complete, so the caller does not count the peer as asked.
	finish := func(complete bool) (int, int, bool, error) {
		if !branchRead && !group.HasCheckpoint(unplaced.canonical) {
			// This also explains what was left unplaced.
			complete = false
			if firstErr == nil {
				firstErr = branchErr
			}
		} else if firstErr == nil {
			firstErr = unplaced.failure(group)
		}
		if firstErr == nil {
			firstErr = owed
		}
		return checkpoints, records, complete, firstErr
	}
	for round := 0; round < rounds; round++ {
		canonical := group.Canonical()
		request := MembershipSyncRequest{
			Version:        1,
			RequestID:      fmt.Sprintf("membership-%d-%d", time.Now().UnixNano(), round),
			GroupID:        group.GroupID(),
			Capability:     capability,
			HaveSequence:   canonical.Sequence,
			HaveCheckpoint: canonical.ID,
			AfterTimestamp: cursorTimestamp,
			AfterID:        cursorID,
			Limit:          maxMembershipRecords,
			Deltas:         true,
		}
		response, requestErr := RequestMembership(ctx, h, remote, request)
		if requestErr != nil {
			if response.Error == SyncNotMember && group.IsMemberID(self) {
				// The peer refused us and said why, with a record we can
				// check. Applying it makes this node's own view of itself
				// correct, which is the point: a node that has been removed
				// should know. The record only counts as an eviction if the
				// projection actually drops us — a stored record that changed
				// nothing proves nothing.
				for _, record := range response.Records {
					if applied, applyErr := group.Apply(record); applyErr == nil && applied {
						records++
					}
				}
				if !group.IsMemberID(self) {
					return checkpoints, records, true, ErrRemoved
				}
			}
			if firstErr == nil {
				firstErr = requestErr
			}
			// Also say when this node's own store is what fails.
			if owed = group.Settle(); owed != nil {
				firstErr = errors.Join(firstErr, owed)
			}
			return checkpoints, records, false, firstErr
		}
		unplaced.canonical = response.Canonical
		progressed := false
		if err := applyCheckpoints(ctx, group, response, func(_ membership.Checkpoint, applied bool, applyErr error) {
			if applied {
				checkpoints++
				progressed = true // an error is then only a move still owed
			} else if applyErr != nil && !unplaced.skip(applyErr) && firstErr == nil {
				firstErr = applyErr
			}
		}); err != nil {
			return checkpoints, records, false, err
		}
		if cursorTimestamp == 0 && cursorID == (entmoot.RosterEntryID{}) {
			judgedBy = group.Canonical().ID
		}
		for _, record := range response.Records {
			applied, applyErr := group.Apply(record)
			if applyErr != nil {
				// A peer one checkpoint behind still holds records our
				// checkpoint has already folded in, and may serve them. That
				// is not a fault in the peer or in us: the record is
				// accounted for either way.
				if firstErr == nil && !errors.Is(applyErr, membership.ErrStale) {
					firstErr = applyErr
				}
				continue
			}
			if applied {
				records++
				progressed = true
			}
		}
		if (response.Complete || !progressed) && follow(response) {
			continue
		}
		if response.Complete {
			return finish(true)
		}
		// The page was cut short, so continue from where it stopped. A page
		// that neither advanced the cursor nor applied anything would repeat
		// for ever, so stop and let the next round try another peer.
		advanced := (response.NextTimestamp != 0 || response.NextID != (entmoot.RosterEntryID{})) &&
			(response.NextTimestamp != cursorTimestamp || response.NextID != cursorID)
		if !advanced && !progressed {
			return finish(false)
		}
		if advanced {
			cursorTimestamp = response.NextTimestamp
			cursorID = response.NextID
		}
	}
	owed = group.Settle()
	return finish(false)
}

// FetchWindow asks a peer for the signed window that closing ends and
// keeps it once it verifies (see membership.Group.FillWindow). It reports false
// without an error when the peer does not have it either.
func FetchWindow(ctx context.Context, h host.Host, remote peer.AddrInfo, group *membership.Group, closing membership.Checkpoint) (bool, error) {
	var window membership.SignedWindow
	var cursorTimestamp int64
	var cursorID entmoot.RosterEntryID
	for round := 0; ; round++ {
		response, err := RequestMembership(ctx, h, remote, MembershipSyncRequest{
			Version:        1,
			RequestID:      fmt.Sprintf("window-%d-%d", time.Now().UnixNano(), round),
			GroupID:        group.GroupID(),
			AfterTimestamp: cursorTimestamp,
			AfterID:        cursorID,
			Limit:          maxMembershipRecords,
			Window:         &closing.ID,
		})
		if err != nil {
			return false, err
		}
		window.Signature = response.WindowSignature
		window.Records = append(window.Records, response.Records...)
		if uint64(len(window.Records)) > closing.Covered || !response.Complete && len(response.Records) == 0 {
			return false, fmt.Errorf("libp2p: peer answered with %d records for a window of %d", len(window.Records), closing.Covered)
		}
		if response.Complete {
			break
		}
		last := response.Records[len(response.Records)-1]
		cursorTimestamp, cursorID = last.Timestamp, last.ID
	}
	if len(window.Records) == 0 {
		return false, nil
	}
	if err := group.FillWindow(closing.ID, window); err != nil {
		return false, err
	}
	return true, nil
}

// joinRoundInterval paces repeat rounds over the join candidates that timed
// out. It equals libp2p's first per-address dial backoff (swarm.BackoffBase),
// so the next round normally dials afresh rather than meeting "dial backoff".
const joinRoundInterval = 5 * time.Second

// JoinGroupVia joins through the first candidate that admits this node. Every
// candidate gets one attempt, in order, before any is tried again, so a stalled
// address costs one libp2p dial (15s, whatever ctx allows) and never the
// budget the later addresses need. While ctx has a deadline left, candidates
// whose connection timed out - at any phase: proxy CONNECT, TLS, WebSocket
// upgrade, security handshake or muxer - or met the backoff such a failure
// leaves, get further rounds. serve recovers from such a stall on its next
// membership round; a join would otherwise fail its whole -timeout on one
// stalled connection. Only the connection is retried: a candidate that
// refused, presented the wrong identity, failed validation or answered the
// join is not asked again, and a context without a deadline gets one round.
// It returns the candidate that admitted the join.
func JoinGroupVia(ctx context.Context, h host.Host, candidates []peer.AddrInfo, root string, identity *keystore.Identity, capability entmoot.BootstrapCapability, applicant entmoot.NodeInfo) (*membership.Group, peer.AddrInfo, error) {
	if len(candidates) == 0 {
		return nil, peer.AddrInfo{}, errors.New("libp2p: no join candidates")
	}
	pending := candidates
	var first, last error
	unreachable := true
	for round := 1; ; round++ {
		var stalled []peer.AddrInfo
		for _, remote := range pending {
			group, err := JoinGroup(ctx, h, remote, root, identity, capability, applicant)
			if err == nil {
				return group, remote, nil
			}
			if first == nil {
				first = err
			}
			last = err
			unreachable = unreachable && joinUnreachable(err, remote)
			if joinConnectTimedOut(err) {
				stalled = append(stalled, remote)
			}
		}
		_, bounded := ctx.Deadline()
		if len(stalled) == 0 || !bounded || ctx.Err() != nil {
			return nil, peer.AddrInfo{}, withNoProxyHint(joinRoundsError(round, first, last), unreachable)
		}
		timer := time.NewTimer(joinRoundInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, peer.AddrInfo{}, withNoProxyHint(joinRoundsError(round, first, last), unreachable)
		case <-timer.C:
		}
		pending = stalled
	}
}

// joinConnectError marks a join that never got a connection, so nothing was
// sent and trying the same candidate again is safe.
type joinConnectError struct {
	remote peer.ID
	err    error
}

func (e *joinConnectError) Error() string {
	return fmt.Sprintf("libp2p: connect %s: %v", e.remote, e.err)
}

func (e *joinConnectError) Unwrap() error { return e.err }

// joinConnectTimedOut reports a join connection that ran out of time, or was
// refused only because an earlier one did.
func joinConnectTimedOut(err error) bool {
	var connectErr *joinConnectError
	if !errors.As(err, &connectErr) {
		return false
	}
	return errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, os.ErrDeadlineExceeded) ||
		errors.Is(err, swarm.ErrDialBackoff)
}

// joinRoundsError returns a single round's last error unchanged, as a join
// always did, and otherwise keeps the first failure too: later ones are often
// just the backoff it caused.
func joinRoundsError(rounds int, first, last error) error {
	if rounds == 1 {
		return last
	}
	return fmt.Errorf("libp2p: join failed after %d rounds; first: %w; last: %w", rounds, first, last)
}

// withNoProxyHint points a join that could reach nothing, on a host with no
// proxy configured, at the one setting a proxy-only network needs.
func withNoProxyHint(err error, unreachable bool) error {
	if !unreachable {
		return err
	}
	for _, key := range []string{"HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"} {
		if os.Getenv(key) != "" {
			return err
		}
	}
	return fmt.Errorf("%w (no proxy configured; if this host reaches the internet only through an HTTP proxy, set HTTPS_PROXY)", err)
}

// joinUnreachable reports a join that never connected because every address
// met an unreachable network or failed DNS. A failed DNS lookup leaves no dial
// error of its own: the swarm drops the name and reports no good addresses.
func joinUnreachable(err error, remote peer.AddrInfo) bool {
	var connectErr *joinConnectError
	if !errors.As(err, &connectErr) {
		return false
	}
	var dialErr *swarm.DialError
	if errors.As(err, &dialErr) && len(dialErr.DialErrors) > 0 {
		for _, failed := range dialErr.DialErrors {
			if !networkUnreachable(failed.Cause) {
				return false
			}
		}
		return true
	}
	if errors.Is(err, swarm.ErrNoGoodAddresses) {
		return slices.ContainsFunc(remote.Addrs, func(address multiaddr.Multiaddr) bool {
			if len(address) == 0 {
				return false
			}
			switch address[0].Code() {
			case multiaddr.P_DNS, multiaddr.P_DNS4, multiaddr.P_DNS6, multiaddr.P_DNSADDR:
				return true
			}
			return false
		})
	}
	return networkUnreachable(err)
}

func networkUnreachable(err error) bool {
	var dnsErr *net.DNSError
	return errors.Is(err, syscall.ENETUNREACH) || errors.As(err, &dnsErr)
}

// JoinGroup is how a non-member gets in. It reads the group's checkpoint with
// the invite, signs its own join record, and hands that record to the peer it
// read from, which is an ordinary membership exchange: there is no enrollment
// authority to ask, because the invite already is the authorisation.
func JoinGroup(ctx context.Context, h host.Host, remote peer.AddrInfo, root string, identity *keystore.Identity, capability entmoot.BootstrapCapability, applicant entmoot.NodeInfo) (*membership.Group, error) {
	request := MembershipSyncRequest{
		Version:    1,
		RequestID:  fmt.Sprintf("join-%d", time.Now().UnixNano()),
		GroupID:    capability.GroupID,
		Capability: &capability,
		Limit:      maxMembershipRecords,
		Deltas:     true,
	}
	if err := h.Connect(ctx, remote); err != nil {
		return nil, &joinConnectError{remote: remote.ID, err: err}
	}
	response, err := RequestMembership(ctx, h, remote, request)
	if err != nil {
		return nil, err
	}
	if len(response.Checkpoints) == 0 {
		return nil, errors.New("libp2p: peer served no membership checkpoint")
	}
	// The invite pins the founder's key, and that is the joiner's only anchor:
	// everything else in the answer is checked against it. A peer that served
	// a group founded by somebody else — its own, say — would otherwise be
	// installed as if it were the group the invite names.
	anchor := response.Checkpoints[0]
	invitedFounder, err := entmoot.ResolvedMemberID(capability.Founder)
	if err != nil {
		return nil, fmt.Errorf("libp2p: invite names an unusable founder: %w", err)
	}
	servedFounder, err := entmoot.ResolvedMemberID(anchor.Founder)
	if err != nil || servedFounder != invitedFounder ||
		!bytes.Equal(anchor.Founder.EntmootPubKey, capability.Founder.EntmootPubKey) {
		return nil, errors.New("libp2p: served checkpoint names a different founder than the invite")
	}
	group, err := membership.AdoptForJoin(root, anchor)
	if err != nil {
		return nil, err
	}
	if err := completeJoin(ctx, h, remote, group, identity, capability, applicant, response); err != nil {
		// The store exists only for this join. Left behind, it would make
		// running the join again fail on a store that already exists, and a
		// join refused because a checkpoint landed while it was in flight is
		// one that should simply be run again.
		_ = group.Discard()
		return nil, err
	}
	return group, nil
}

// completeJoin brings a freshly adopted group up to what the peer served,
// signs the join against it and hands the join to the peer.
func completeJoin(ctx context.Context, h host.Host, remote peer.AddrInfo, group *membership.Group, identity *keystore.Identity, capability entmoot.BootstrapCapability, applicant entmoot.NodeInfo, response MembershipSyncResponse) error {
	unplaced := &unplacedCheckpoints{canonical: response.Canonical}
	for _, checkpoint := range response.Checkpoints[1:] {
		if _, err := group.ApplyCheckpoint(checkpoint); err != nil {
			if unplaced.skip(err) {
				continue
			}
			return err
		}
	}
	for _, delta := range response.Deltas {
		if _, err := group.ApplyCheckpointDelta(delta); err != nil && !unplaced.skip(err) {
			return err
		}
	}
	for _, record := range response.Records {
		if _, err := group.Apply(record); err != nil {
			// The same tolerance a pull has: a record the checkpoint we just
			// adopted already accounts for is not a reason to refuse a join.
			if errors.Is(err, membership.ErrStale) {
				continue
			}
			return err
		}
	}
	// The first answer may have been cut short by a page limit, and the join
	// has to be signed against the newest membership this node can reach, or a
	// record it has not seen yet could make the join ineffective.
	if !response.Complete && applicant.MemberID != nil {
		_, _, complete, err := fetchMembership(ctx, h, remote, group, *applicant.MemberID, &capability, maxJoinRounds, unplaced)
		if err != nil && !errors.Is(err, ErrRemoved) {
			return err
		}
		if !complete {
			return errors.New("libp2p: peer stopped serving membership before it was complete")
		}
	}
	if err := unplaced.failure(group); err != nil {
		return err
	}
	record := membership.Record{Kind: membership.KindJoin, Subject: applicant, Invite: &capability}
	signed, err := group.SignRecord(identity, record)
	if err != nil {
		return err
	}
	// The record is valid and stored, which is not the same as effective: a
	// banned identity, a spent invite or one signed by a demoted admin all
	// produce a perfectly good record that admits nobody. Say which, in the
	// group's own terms, instead of leaving the caller with "not a member".
	if applicant.MemberID == nil || !group.IsMemberID(*applicant.MemberID) {
		reason := membership.ExplainJoin(group.State(), signed)
		if reason == "" {
			reason = "the group did not admit this identity"
		}
		return fmt.Errorf("libp2p: join not admitted: %s", reason)
	}
	// Publish the join by handing it back: the peer applies it under the same
	// rules this node just did, and gossip carries it to everyone else.
	return PushMembershipRecord(ctx, h, remote, capability.GroupID, signed, &capability)
}

// PushMembershipRecord hands one signed record to a peer. A joiner uses it for
// its own join record, and it is also how a member that has just signed a
// change gets it out without waiting for the next pull.
func PushMembershipRecord(ctx context.Context, h host.Host, remote peer.AddrInfo, groupID entmoot.GroupID, record membership.Record, capability *entmoot.BootstrapCapability) error {
	request := MembershipPushRequest{
		Version:   1,
		RequestID: fmt.Sprintf("push-%d", time.Now().UnixNano()),
		GroupID:   groupID,
		Record:    record,
	}
	if capability != nil {
		request.Capability = capability
	}
	var response MembershipPushResponse
	if err := requestResponse(ctx, h, remote, MembershipPushProtocol, request, maxMembershipResponse, &response, maxSyncRequestBytes); err != nil {
		return err
	}
	if response.Version != 1 || response.RequestID != request.RequestID {
		return errors.New("libp2p: membership push response does not answer the request")
	}
	if response.Error != "" {
		if response.Reason != "" {
			return fmt.Errorf("libp2p: membership push: %s: %s", response.Error, response.Reason)
		}
		return fmt.Errorf("libp2p: membership push: %s", response.Error)
	}
	return nil
}

// MembershipPushRequest carries one signed record to a peer.
type MembershipPushRequest struct {
	Version    uint8                        `json:"version"`
	RequestID  string                       `json:"request_id"`
	GroupID    entmoot.GroupID              `json:"group_id"`
	Capability *entmoot.BootstrapCapability `json:"capability,omitempty"`
	Record     membership.Record            `json:"record"`
}

// MembershipPushResponse reports whether the record was accepted. Applied is
// false for a record the receiver already held, which is not an error: the
// same statement twice is the same statement.
type MembershipPushResponse struct {
	Version   uint8         `json:"version"`
	RequestID string        `json:"request_id"`
	Applied   bool          `json:"applied"`
	Error     SyncErrorCode `json:"error,omitempty"`
	// Reason explains a refusal in the group's own terms, so a joiner learns
	// that its invite expired rather than just "rejected".
	Reason string `json:"reason,omitempty"`
}

// handleMembershipPush accepts a record from a peer. A capability admits a
// joiner pushing its own join; members push under their membership.
func (s *SyncServer) handleMembershipPush(stream network.Stream) {
	defer stream.Close()
	_ = stream.SetDeadline(time.Now().Add(10 * time.Second))
	var request MembershipPushRequest
	if err := decodeJSONLimit(stream, maxMembershipResponse, &request); err != nil {
		s.writePush(stream, MembershipPushResponse{Version: 1, Error: SyncMalformed})
		return
	}
	response := MembershipPushResponse{Version: 1, RequestID: request.RequestID}
	if request.Version != 1 || request.RequestID == "" {
		response.Error = SyncMalformed
		s.writePush(stream, response)
		return
	}
	if err := s.authorize(stream, request.GroupID, request.Capability, MembershipPushProtocol); err != nil {
		response.Error = refusalCode(err)
		s.writePush(stream, response)
		return
	}
	group, ok := s.Group(request.GroupID)
	if !ok { // gone since authorize found it
		response.Error = SyncInternal
		s.writePush(stream, response)
		return
	}
	applied, err := group.Apply(request.Record)
	if err != nil {
		response.Error = SyncMalformed
		response.Reason = err.Error()
		if errors.Is(err, entmoot.ErrRosterReject) && !errors.Is(err, membership.ErrStale) {
			// The record verified but the group would not have it: say why, in
			// the group's terms, so a joiner can tell a bad invite from a bad
			// signature. A stale record is refused for its date alone, and
			// saying so tells a joiner to run the join again.
			response.Reason = membership.ExplainJoin(group.State(), request.Record)
		}
		s.writePush(stream, response)
		return
	}
	response.Applied = applied
	if applied && s.MembershipGossip != nil {
		// Forward it once, so a join reaches members the joiner never spoke
		// to without the joiner needing addresses for any of them.
		s.MembershipGossip(request.GroupID, request.Record)
	}
	s.writePush(stream, response)
}

func (s *SyncServer) writePush(stream network.Stream, response MembershipPushResponse) {
	resetOnWriteError(stream, encodeJSONLimit(stream, response, maxSyncRequestBytes))
}
