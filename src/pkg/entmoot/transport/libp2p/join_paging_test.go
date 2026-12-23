package libp2ptransport

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	libp2p "github.com/libp2p/go-libp2p"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/keystore"
	"entmoot/pkg/entmoot/membership"
	"entmoot/pkg/entmoot/store/storetest"
	"github.com/libp2p/go-libp2p/core/host"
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
	checkpoints, records := map[entmoot.RosterEntryID]bool{}, map[entmoot.RosterEntryID]bool{}
	request := MembershipSyncRequest{Version: 1, GroupID: group.GroupID(), Limit: maxMembershipRecords}
	for page := 0; ; page++ {
		request.RequestID = fmt.Sprintf("walk-%d", page)
		response, err := RequestMembership(ctx, h, remote, request)
		if err != nil {
			t.Fatal(err)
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
