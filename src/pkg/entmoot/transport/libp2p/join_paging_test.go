package libp2ptransport

import (
	"context"
	"encoding/json"
	"slices"
	"testing"
	"time"

	libp2p "github.com/libp2p/go-libp2p"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/membership"
	"entmoot/pkg/entmoot/store/storetest"
	"github.com/libp2p/go-libp2p/core/peer"
)

// A joiner is not a member until its record lands, so it needs its invite on
// every membership page, and it must reach the newest checkpoint however many
// pages and fetches that takes.
func TestJoinGroupWithMembershipLargerThanOnePage(t *testing.T) {
	for _, test := range []struct {
		name        string
		checkpoints int // signed after the first
		pending     int // records no checkpoint covers
		cutBySize   bool
	}{
		{name: "one page exactly", checkpoints: maxMembershipCheckpoints - 1},
		{name: "one checkpoint past a page", checkpoints: maxMembershipCheckpoints},
		{name: "more pages than one fetch", checkpoints: maxMembershipCheckpoints*(maxMembershipRounds+1) + 1},
		{name: "answers cut by size", checkpoints: 9, pending: 9, cutBySize: true},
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
				if i < 10 { // enough to make them differ in size; each costs a disk sync
					join()
				}
				if _, signed, err := group.SignCheckpoint(founder, true); err != nil || !signed {
					t.Fatalf("checkpoint %d: signed %v: %v", i+1, signed, err)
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
				server.membershipLimit = largest + 4096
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
		})
	}
}
