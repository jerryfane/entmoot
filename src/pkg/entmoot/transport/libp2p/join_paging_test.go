package libp2ptransport

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	libp2p "github.com/libp2p/go-libp2p"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/keystore"
	"entmoot/pkg/entmoot/membership"
	"entmoot/pkg/entmoot/store/storetest"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
)

// A joiner is not a member until its record lands, so it needs its invite on
// every membership page, and it must reach the newest checkpoint however many
// pages and fetches that takes.
func TestJoinGroupWithMembershipLargerThanOnePage(t *testing.T) {
	for _, test := range []struct {
		name        string
		checkpoints int  // signed after the first
		pending     int  // records no checkpoint covers
		siblings    bool // checkpoints also have a losing one, sorted before them by id
		cutBySize   bool
	}{
		{name: "one page exactly", checkpoints: maxMembershipCheckpoints - 1},
		{name: "one checkpoint past a page", checkpoints: maxMembershipCheckpoints},
		{name: "more pages than one fetch", checkpoints: maxMembershipCheckpoints*(maxMembershipRounds+1) + 1},
		{name: "answers cut by size", checkpoints: 9, pending: 9, cutBySize: true},
		{name: "only the first checkpoint fits", checkpoints: 1, cutBySize: true},
		{name: "page ends between siblings", checkpoints: 6, siblings: true},
		{name: "size cut between siblings", checkpoints: 6, siblings: true, cutBySize: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
			defer cancel()
			founder, joiner := mustIdentity(t), mustIdentity(t)
			serverHost, _, err := NewHost(ctx, founder, libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
			if err != nil {
				t.Fatal(err)
			}
			defer serverHost.Close()
			joinerHost, joinerBinding, err := NewHost(ctx, joiner, libp2p.NoListenAddrs)
			if err != nil {
				t.Fatal(err)
			}
			defer joinerHost.Close()
			groupID, group := mustInviteOnlyGroup(t, t.TempDir(), founder)
			join := func() {
				member := mustIdentity(t)
				mustJoinWithInvite(t, group, member, mustInvite(t, group, founder, member.PublicKey, 1, nil))
			}
			for i := 0; i < test.checkpoints; i++ {
				if test.siblings {
					// A checkpoint is dated by the join it covers: leave room between
					// this one and the previous for losers dated earlier.
					time.Sleep(25 * time.Millisecond)
				}
				if i < 10 { // enough to make them differ in size; each costs a disk sync
					join()
				}
				winner, signed, err := group.SignCheckpoint(founder, true)
				if err != nil || !signed {
					t.Fatalf("checkpoint %d: signed %v: %v", i+1, signed, err)
				}
				if test.siblings {
					addLosingSibling(t, group, founder, winner)
				}
			}
			for i := 0; i < test.pending; i++ {
				join()
			}
			messages := storetest.New(t)
			defer messages.Close()
			server := SyncServer{
				Host:  serverHost,
				Store: messages,
				Group: func(want entmoot.GroupID) (*membership.Group, bool) { return group, want == groupID },
			}
			if test.cutBySize {
				all, largest := 0, 0
				for _, checkpoint := range group.CheckpointsSince(0) {
					encoded, err := json.Marshal(checkpoint)
					if err != nil {
						t.Fatal(err)
					}
					all += len(encoded)
					largest = max(largest, len(encoded))
				}
				server.membershipLimit = largest * 3 / 2
				if server.membershipLimit >= all {
					t.Fatalf("limit %d holds all %d checkpoint bytes, so nothing is cut", server.membershipLimit, all)
				}
			}
			if err := server.Install(); err != nil {
				t.Fatal(err)
			}

			invite := mustInvite(t, group, founder, joiner.PublicKey, 0, []string{serverHost.ID().String()})
			local, err := JoinGroup(ctx, joinerHost, peer.AddrInfo{ID: serverHost.ID(), Addrs: serverHost.Addrs()},
				t.TempDir(), joiner, invite, mustNode(t, joiner))
			if err != nil {
				t.Fatal(err)
			}
			defer local.Close()
			if !group.IsMemberID(joinerBinding.MemberID) {
				t.Fatal("the served group did not accept the join")
			}
			if local.Canonical().ID != group.Canonical().ID || !slices.Equal(local.MemberIDs(), group.MemberIDs()) {
				t.Fatalf("joiner stopped at checkpoint %d with %d members, server is at %d with %d",
					local.Canonical().Sequence, len(local.MemberIDs()), group.Canonical().Sequence, len(group.MemberIDs()))
			}
			if test.cutBySize && test.pending > 0 {
				// Records already read, checkpoints still missing: the answer has room
				// for checkpoints only, and must not send the caller back to the start.
				read := group.Pending()[test.pending/2]
				response, err := RequestMembership(ctx, joinerHost, peer.AddrInfo{ID: serverHost.ID(), Addrs: serverHost.Addrs()}, MembershipSyncRequest{
					Version: 1, RequestID: "cursor", GroupID: groupID, Limit: maxMembershipRecords,
					AfterTimestamp: read.Timestamp, AfterID: read.ID,
				})
				if err != nil {
					t.Fatal(err)
				}
				if response.Complete || len(response.Records) != 0 {
					t.Fatalf("complete %v with %d records, want an answer cut to checkpoints", response.Complete, len(response.Records))
				}
				if response.NextTimestamp != read.Timestamp || response.NextID != read.ID {
					t.Fatalf("the cut answer moved the cursor from %d to %d", read.Timestamp, response.NextTimestamp)
				}
			}
			walkFromLastAnswer(t, ctx, joinerHost, peer.AddrInfo{ID: serverHost.ID(), Addrs: serverHost.Addrs()}, group)
		})
	}
}

// addLosingSibling stores a checkpoint of the winner's sequence that loses to it
// for being dated earlier, and whose id sorts first. About one winner in 18 has
// an id too low to find one, and then stays alone at its sequence.
func addLosingSibling(t *testing.T, group *membership.Group, founder *keystore.Identity, winner membership.Checkpoint) {
	t.Helper()
	for earlier := int64(1); earlier < 18; earlier++ {
		loser := winner
		loser.Timestamp -= earlier
		loser, err := membership.SignCheckpoint(founder, mustNode(t, founder), loser)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Compare(loser.ID[:], winner.ID[:]) > 0 {
			continue
		}
		if applied, err := group.ApplyCheckpoint(loser); err != nil || !applied {
			t.Fatalf("losing sibling: applied %v: %v", applied, err)
		}
		if group.Canonical().ID != winner.ID {
			t.Fatal("the earlier sibling became canonical")
		}
		return
	}
}

// walkFromLastAnswer reads the whole membership like entmoot-lite's roster():
// everything it asks for next comes from the last answer alone.
func walkFromLastAnswer(t *testing.T, ctx context.Context, h host.Host, remote peer.AddrInfo, group *membership.Group) {
	t.Helper()
	walkFromLastAnswerWithLimit(t, ctx, h, remote, group, maxMembershipRecords)
}

func walkFromLastAnswerWithLimit(t *testing.T, ctx context.Context, h host.Host, remote peer.AddrInfo, group *membership.Group, recordLimit int) {
	t.Helper()
	checkpoints, records := map[entmoot.RosterEntryID]bool{}, map[entmoot.RosterEntryID]bool{}
	request := MembershipSyncRequest{Version: 1, GroupID: group.GroupID(), Limit: recordLimit}
	for page := 0; ; page++ {
		request.RequestID = fmt.Sprintf("walk-%d", page)
		response, err := RequestMembership(ctx, h, remote, request)
		if err != nil {
			t.Fatal(err)
		}
		if request.AfterTimestamp != 0 || request.AfterID != (entmoot.RosterEntryID{}) {
			if response.NextTimestamp == 0 && response.NextID == (entmoot.RosterEntryID{}) {
				t.Fatalf("page %d reset non-empty record cursor (%d) to empty", page, request.AfterTimestamp)
			}
			if response.NextTimestamp < request.AfterTimestamp ||
				(response.NextTimestamp == request.AfterTimestamp && bytes.Compare(response.NextID[:], request.AfterID[:]) < 0) {
				t.Fatalf("page %d moved record cursor backwards from %d to %d", page, request.AfterTimestamp, response.NextTimestamp)
			}
		}
		before := len(checkpoints) + len(records)
		for _, checkpoint := range response.Checkpoints {
			checkpoints[checkpoint.ID] = true
			request.HaveSequence, request.HaveCheckpoint = checkpoint.Sequence, checkpoint.ID
		}
		for _, record := range response.Records {
			records[record.ID] = true
		}
		if response.Complete {
			break
		}
		if len(checkpoints)+len(records) == before {
			t.Fatalf("page %d of a walk from the last answer brought nothing new", page)
		}
		request.AfterTimestamp, request.AfterID = response.NextTimestamp, response.NextID
	}
	if !checkpoints[group.Canonical().ID] {
		t.Fatal("a walk from the last answer never got the canonical checkpoint")
	}
	for _, record := range group.Pending() {
		if !records[record.ID] {
			t.Fatalf("a walk from the last answer never got record %s", record.ID)
		}
	}
}

// A checkpoint page with no records left to send must keep the caller's record
// cursor instead of returning an empty one (issue #352).
func TestMembershipAnswerPreservesCursorWhenOnlyCheckpointsRemain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	founder, client := mustIdentity(t), mustIdentity(t)
	serverHost, _, err := NewHost(ctx, founder, libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	defer serverHost.Close()
	clientHost, _, err := NewHost(ctx, client, libp2p.NoListenAddrs)
	if err != nil {
		t.Fatal(err)
	}
	defer clientHost.Close()

	clock := time.Now().Add(-30 * time.Second)
	groupID := mustGroupID(t)
	group, err := membership.Create(t.TempDir(), founder, mustNode(t, founder), groupID, membership.DefaultPolicy(), clock.UnixMilli())
	if err != nil {
		t.Fatal(err)
	}
	defer group.Close()
	group.SetNow(func() time.Time { return clock })

	// Enough checkpoints for 4 checkpoint pages (13 checkpoints = 4+4+4+1) so
	// intermediate pages have checkpoints left after all records are already read.
	for i := 0; i < maxMembershipCheckpoints*3; i++ {
		clock = clock.Add(100 * time.Millisecond)
		if _, signed, err := group.SignCheckpoint(founder, true); err != nil || !signed {
			t.Fatalf("checkpoint %d: signed=%v err=%v", i+1, signed, err)
		}
	}
	// Admit the client and add pending records after the canonical checkpoint.
	clock = clock.Add(100 * time.Millisecond)
	mustJoinWithInvite(t, group, client, mustInvite(t, group, founder, client.PublicKey, 1, nil))
	for i := 0; i < 6; i++ {
		clock = clock.Add(10 * time.Millisecond)
		member := mustIdentity(t)
		mustJoinWithInvite(t, group, member, mustInvite(t, group, founder, member.PublicKey, 1, nil))
	}

	messages := storetest.New(t)
	defer messages.Close()
	server := SyncServer{
		Host:  serverHost,
		Store: messages,
		Group: func(want entmoot.GroupID) (*membership.Group, bool) { return group, want == groupID },
	}
	if err := server.Install(); err != nil {
		t.Fatal(err)
	}
	remote := peer.AddrInfo{ID: serverHost.ID(), Addrs: serverHost.Addrs()}

	pending := group.Pending()
	last := pending[len(pending)-1]
	response, err := RequestMembership(ctx, clientHost, remote, MembershipSyncRequest{
		Version:        1,
		RequestID:      "cursor-preserved",
		GroupID:        groupID,
		AfterTimestamp: last.Timestamp,
		AfterID:        last.ID,
		Limit:          maxMembershipRecords,
	})
	if err != nil {
		t.Fatal(err)
	}
	if response.Complete {
		t.Fatal("expected incomplete response while checkpoints remain")
	}
	if len(response.Records) != 0 {
		t.Fatalf("expected 0 records after last cursor, got %d", len(response.Records))
	}
	if response.NextTimestamp != last.Timestamp || response.NextID != last.ID {
		t.Fatalf("cursor changed from (%d, %s) to (%d, %s)", last.Timestamp, last.ID, response.NextTimestamp, response.NextID)
	}

	// Walk with a small record limit so records finish on page 1 while
	// checkpoints still span pages 2 and 3.
	walkFromLastAnswerWithLimit(t, ctx, clientHost, remote, group, 4)
}

// A losing branch longer than one checkpoint whose first sibling falls after a
// page cut leaves later checkpoints on that branch without a predecessor on the
// caller. The join must still succeed once the caller reaches the peer's
// canonical checkpoint (issue #353).
func TestJoinGroupWithMultiCheckpointLosingBranchCutAcrossPages(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	founder, joiner := mustIdentity(t), mustIdentity(t)
	serverHost, _, err := NewHost(ctx, founder, libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	defer serverHost.Close()
	joinerHost, joinerBinding, err := NewHost(ctx, joiner, libp2p.NoListenAddrs)
	if err != nil {
		t.Fatal(err)
	}
	defer joinerHost.Close()

	clock := time.Now().Add(-30 * time.Second)
	groupID := mustGroupID(t)
	group, err := membership.Create(t.TempDir(), founder, mustNode(t, founder), groupID, membership.DefaultPolicy(), clock.UnixMilli())
	if err != nil {
		t.Fatal(err)
	}
	defer group.Close()
	group.SetNow(func() time.Time { return clock })

	winners := []membership.Checkpoint{group.Canonical()}
	for i := 0; i < 6; i++ {
		clock = clock.Add(100 * time.Millisecond)
		member := mustIdentity(t)
		mustJoinWithInvite(t, group, member, mustInvite(t, group, founder, member.PublicKey, 1, nil))
		clock = clock.Add(10 * time.Millisecond)
		winner, signed, err := group.SignCheckpoint(founder, true)
		if err != nil || !signed {
			t.Fatalf("checkpoint %d: signed=%v err=%v", i+1, signed, err)
		}
		winners = append(winners, winner)
	}
	// Place one loser at sequence 1 so page 1 of size 4 is [0, 1a, 1b, 2a],
	// cutting right between 2a and 2b. Then grow the losing branch from 1a
	// through 2b -> 3b -> 4b -> 5b so page 2 carries 3b, 4b whose predecessors
	// the joiner never received.
	addLosingBranch(t, group, founder, winners, 0, 1, 1)
	addLosingBranch(t, group, founder, winners, 1, 4, 2)

	messages := storetest.New(t)
	defer messages.Close()
	server := SyncServer{
		Host:  serverHost,
		Store: messages,
		Group: func(want entmoot.GroupID) (*membership.Group, bool) { return group, want == groupID },
	}
	if err := server.Install(); err != nil {
		t.Fatal(err)
	}
	remote := peer.AddrInfo{ID: serverHost.ID(), Addrs: serverHost.Addrs()}

	invite := mustInvite(t, group, founder, joiner.PublicKey, 0, []string{serverHost.ID().String()})
	local, err := JoinGroup(ctx, joinerHost, remote, t.TempDir(), joiner, invite, mustNode(t, joiner))
	if err != nil {
		t.Fatalf("join failed with multi-checkpoint losing branch: %v", err)
	}
	defer local.Close()
	if !group.IsMemberID(joinerBinding.MemberID) {
		t.Fatal("the served group did not accept the join")
	}
	if local.Canonical().ID != group.Canonical().ID || !slices.Equal(local.MemberIDs(), group.MemberIDs()) {
		t.Fatalf("joiner at seq %d (%d members), server at seq %d (%d members)",
			local.Canonical().Sequence, len(local.MemberIDs()), group.Canonical().Sequence, len(group.MemberIDs()))
	}
	walkFromLastAnswer(t, ctx, joinerHost, remote, group)
}

// Skipping ErrUnknownPrevious while paging must not hide a broken chain: if
// the caller never reaches the peer's canonical checkpoint, JoinGroup must
// fail and report ErrUnknownPrevious.
func TestJoinGroupFailsWhenPeerCanonicalIsUnreachable(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	founder, joiner := mustIdentity(t), mustIdentity(t)
	serverHost, _, err := NewHost(ctx, founder, libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	defer serverHost.Close()
	joinerHost, _, err := NewHost(ctx, joiner, libp2p.NoListenAddrs)
	if err != nil {
		t.Fatal(err)
	}
	defer joinerHost.Close()

	clock := time.Now().Add(-30 * time.Second)
	groupID := mustGroupID(t)
	group, err := membership.Create(t.TempDir(), founder, mustNode(t, founder), groupID, membership.DefaultPolicy(), clock.UnixMilli())
	if err != nil {
		t.Fatal(err)
	}
	defer group.Close()
	group.SetNow(func() time.Time { return clock })

	cp0 := group.Canonical()
	clock = clock.Add(100 * time.Millisecond)
	if _, _, err := group.SignCheckpoint(founder, true); err != nil {
		t.Fatal(err)
	}
	clock = clock.Add(100 * time.Millisecond)
	cp2, _, err := group.SignCheckpoint(founder, true)
	if err != nil {
		t.Fatal(err)
	}

	// Serve [cp0] on page 1 and [cp2] (omitting cp1) on page 2, naming cp2 as
	// canonical.
	page := 0
	serverHost.SetStreamHandler(MembershipProtocol, func(stream network.Stream) {
		defer stream.Close()
		var req MembershipSyncRequest
		if err := decodeJSONLimit(stream, maxSyncRequestBytes, &req); err != nil {
			return
		}
		resp := MembershipSyncResponse{
			Version:           1,
			RequestID:         req.RequestID,
			GroupID:           req.GroupID,
			Canonical:         cp2.ID,
			CanonicalSequence: cp2.Sequence,
		}
		if page == 0 {
			resp.Checkpoints = []membership.Checkpoint{cp0}
			resp.Complete = false
		} else {
			resp.Checkpoints = []membership.Checkpoint{cp2}
			resp.Complete = true
		}
		page++
		_ = encodeJSONLimit(stream, resp, maxMembershipResponse)
	})

	invite := mustInvite(t, group, founder, joiner.PublicKey, 0, []string{serverHost.ID().String()})
	_, err = JoinGroup(ctx, joinerHost, peer.AddrInfo{ID: serverHost.ID(), Addrs: serverHost.Addrs()},
		t.TempDir(), joiner, invite, mustNode(t, joiner))
	if !errors.Is(err, membership.ErrUnknownPrevious) {
		t.Fatalf("expected ErrUnknownPrevious when peer canonical is unreachable, got %v", err)
	}
}

// Property test: random chains with losing branches of 1-4 checkpoints, random
// record counts and size limits, read by both the Go client (JoinGroup and
// FetchMembership) and a walk from the last answer alone.
func TestMembershipPagingProperty(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	rng := rand.New(rand.NewPCG(352, 353))
	for trial := 0; trial < 16; trial++ {
		t.Run(fmt.Sprintf("trial-%02d", trial), func(t *testing.T) {
			founder, joiner, member := mustIdentity(t), mustIdentity(t), mustIdentity(t)
			serverHost, _, err := NewHost(ctx, founder, libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
			if err != nil {
				t.Fatal(err)
			}
			defer serverHost.Close()
			clientHost, joinerBinding, err := NewHost(ctx, joiner, libp2p.NoListenAddrs)
			if err != nil {
				t.Fatal(err)
			}
			defer clientHost.Close()
			memberHost, memberBinding, err := NewHost(ctx, member, libp2p.NoListenAddrs)
			if err != nil {
				t.Fatal(err)
			}
			defer memberHost.Close()

			clock := time.Now().Add(-30 * time.Second)
			groupID := mustGroupID(t)
			group, err := membership.Create(t.TempDir(), founder, mustNode(t, founder), groupID, membership.DefaultPolicy(), clock.UnixMilli())
			if err != nil {
				t.Fatal(err)
			}
			defer group.Close()
			group.SetNow(func() time.Time { return clock })

			// Admit member before checkpoint 1 so it can also pull via FetchMembership.
			clock = clock.Add(10 * time.Millisecond)
			mustJoinWithInvite(t, group, member, mustInvite(t, group, founder, member.PublicKey, 1, nil))

			chainLen := 4 + rng.IntN(9) // 4..12 checkpoints after 0
			winners := []membership.Checkpoint{group.Canonical()}
			for i := 0; i < chainLen; i++ {
				clock = clock.Add(100 * time.Millisecond)
				m := mustIdentity(t)
				mustJoinWithInvite(t, group, m, mustInvite(t, group, founder, m.PublicKey, 1, nil))
				clock = clock.Add(10 * time.Millisecond)
				winner, signed, err := group.SignCheckpoint(founder, true)
				if err != nil || !signed {
					t.Fatalf("checkpoint %d: signed=%v err=%v", i+1, signed, err)
				}
				winners = append(winners, winner)
			}

			// Attach 1..4 losing branches of length 1..4 at random canonical parents.
			branches := 1 + rng.IntN(4)
			for b := 0; b < branches; b++ {
				branchLen := 1 + rng.IntN(4)
				maxStart := chainLen - branchLen
				if maxStart < 0 {
					continue
				}
				start := rng.IntN(maxStart + 1)
				addLosingBranch(t, group, founder, winners, start, branchLen, b+1)
			}

			// Random pending records (0..12).
			pendingCount := rng.IntN(13)
			for i := 0; i < pendingCount; i++ {
				clock = clock.Add(10 * time.Millisecond)
				m := mustIdentity(t)
				mustJoinWithInvite(t, group, m, mustInvite(t, group, founder, m.PublicKey, 1, nil))
			}

			messages := storetest.New(t)
			defer messages.Close()
			server := SyncServer{
				Host:  serverHost,
				Store: messages,
				Group: func(want entmoot.GroupID) (*membership.Group, bool) { return group, want == groupID },
			}
			// Half the trials cut answers by size with a random tight limit.
			if rng.IntN(2) == 0 {
				all, largest := 0, 0
				for _, checkpoint := range group.CheckpointsSince(0) {
					encoded, err := json.Marshal(checkpoint)
					if err != nil {
						t.Fatal(err)
					}
					all += len(encoded)
					largest = max(largest, len(encoded))
				}
				if all > largest*3/2 {
					minLimit := largest * 3 / 2
					server.membershipLimit = minLimit + rng.IntN(all-minLimit)
				}
			}
			if err := server.Install(); err != nil {
				t.Fatal(err)
			}
			remote := peer.AddrInfo{ID: serverHost.ID(), Addrs: serverHost.Addrs()}

			// 1. Join via Go client.
			invite := mustInvite(t, group, founder, joiner.PublicKey, 0, []string{serverHost.ID().String()})
			local, err := JoinGroup(ctx, clientHost, remote, t.TempDir(), joiner, invite, mustNode(t, joiner))
			if err != nil {
				t.Fatalf("JoinGroup (chainLen=%d branches=%d pending=%d limit=%d): %v",
					chainLen, branches, pendingCount, server.membershipLimit, err)
			}
			defer local.Close()
			if !group.IsMemberID(joinerBinding.MemberID) {
				t.Fatal("server did not accept join")
			}
			if local.Canonical().ID != group.Canonical().ID || !slices.Equal(local.MemberIDs(), group.MemberIDs()) {
				t.Fatalf("joiner diverged: seq %d (%d members) vs server seq %d (%d members)",
					local.Canonical().Sequence, len(local.MemberIDs()), group.Canonical().Sequence, len(group.MemberIDs()))
			}

			// 2. Pull via FetchMembership from sequence 0.
			puller, err := membership.AdoptForJoin(t.TempDir(), winners[0])
			if err != nil {
				t.Fatal(err)
			}
			defer puller.Close()
			_, _, complete, err := FetchMembership(ctx, memberHost, remote, puller, memberBinding.MemberID)
			if err != nil {
				t.Fatalf("FetchMembership: %v", err)
			}
			if !complete {
				t.Fatal("FetchMembership did not complete")
			}
			if puller.Canonical().ID != group.Canonical().ID || !slices.Equal(puller.MemberIDs(), group.MemberIDs()) {
				t.Fatalf("puller diverged: seq %d (%d members) vs server seq %d (%d members)",
					puller.Canonical().Sequence, len(puller.MemberIDs()), group.Canonical().Sequence, len(group.MemberIDs()))
			}

			// 3. Walk from last answer alone with a random small record limit.
			recordLimit := 1 + rng.IntN(6)
			walkFromLastAnswerWithLimit(t, ctx, clientHost, remote, group, recordLimit)
		})
	}
}

// addLosingBranch grows a losing branch of length branchLen rooted at
// winners[startSeq]. Each checkpoint is dated strictly after its predecessor
// and strictly before the canonical checkpoint at the same sequence, so the
// canonical chain stays unchanged.
func addLosingBranch(t *testing.T, group *membership.Group, founder *keystore.Identity, winners []membership.Checkpoint, startSeq, branchLen, branchID int) {
	t.Helper()
	wantCanonical := group.Canonical().ID
	prev := winners[startSeq]
	for k := 1; k <= branchLen; k++ {
		winner := winners[startSeq+k]
		ts := prev.Timestamp + int64(branchID)
		if ts >= winner.Timestamp {
			t.Fatalf("no timestamp room for losing branch %d step %d (prev=%d winner=%d)", branchID, k, prev.Timestamp, winner.Timestamp)
		}
		loser := winner
		loser.Sequence = prev.Sequence + 1
		loser.Previous = prev.ID
		loser.Timestamp = ts
		signed, err := membership.SignCheckpoint(founder, mustNode(t, founder), loser)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := group.ApplyCheckpoint(signed); err != nil {
			t.Fatalf("losing branch %d step %d: %v", branchID, k, err)
		}
		if group.Canonical().ID != wantCanonical {
			t.Fatalf("losing branch %d step %d replaced canonical checkpoint", branchID, k)
		}
		prev = signed
	}
}

// The peer may adopt another branch between two pages of a join. The orphan of
// the first page then belongs to the branch it left, and the canonical
// checkpoint that counts is the one it named last.
func TestJoinSurvivesThePeerChangingBranchBetweenPages(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	founder, joiner := mustIdentity(t), mustIdentity(t)
	serverHost, _, err := NewHost(ctx, founder, libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	defer serverHost.Close()
	joinerHost, joinerBinding, err := NewHost(ctx, joiner, libp2p.NoListenAddrs)
	if err != nil {
		t.Fatal(err)
	}
	defer joinerHost.Close()

	clock := time.Now().Add(-30 * time.Second)
	groupID := mustGroupID(t)
	group, err := membership.Create(t.TempDir(), founder, mustNode(t, founder), groupID, membership.DefaultPolicy(), clock.UnixMilli())
	if err != nil {
		t.Fatal(err)
	}
	defer group.Close()
	group.SetNow(func() time.Time { return clock })
	base := group.Canonical()
	clock = clock.Add(100 * time.Millisecond)
	adopted, _, err := group.SignCheckpoint(founder, true)
	if err != nil {
		t.Fatal(err)
	}
	left := base
	for range 2 {
		next := adopted
		next.Sequence, next.Previous, next.Timestamp = left.Sequence+1, left.ID, left.Timestamp+1
		if left, err = membership.SignCheckpoint(founder, mustNode(t, founder), next); err != nil {
			t.Fatal(err)
		}
	}

	messages := storetest.New(t)
	defer messages.Close()
	server := SyncServer{Host: serverHost, Store: messages, Group: func(want entmoot.GroupID) (*membership.Group, bool) { return group, want == groupID }}
	if err := server.Install(); err != nil {
		t.Fatal(err)
	}
	pages := []MembershipSyncResponse{
		{Checkpoints: []membership.Checkpoint{base, left}, Canonical: left.ID, CanonicalSequence: left.Sequence},
		{Checkpoints: []membership.Checkpoint{adopted}, Canonical: adopted.ID, CanonicalSequence: adopted.Sequence, Complete: true},
	}
	serverHost.SetStreamHandler(MembershipProtocol, func(stream network.Stream) {
		defer stream.Close()
		var request MembershipSyncRequest
		if err := decodeJSONLimit(stream, maxSyncRequestBytes, &request); err != nil || len(pages) == 0 {
			return
		}
		response := pages[0]
		pages = pages[1:]
		response.Version, response.RequestID, response.GroupID = 1, request.RequestID, request.GroupID
		_ = encodeJSONLimit(stream, response, maxMembershipResponse)
	})

	invite := mustInvite(t, group, founder, joiner.PublicKey, 0, []string{serverHost.ID().String()})
	local, err := JoinGroup(ctx, joinerHost, peer.AddrInfo{ID: serverHost.ID(), Addrs: serverHost.Addrs()},
		t.TempDir(), joiner, invite, mustNode(t, joiner))
	if err != nil {
		t.Fatalf("join after the peer changed branch: %v", err)
	}
	defer local.Close()
	if !group.IsMemberID(joinerBinding.MemberID) {
		t.Fatal("the served group did not accept the join")
	}
}
