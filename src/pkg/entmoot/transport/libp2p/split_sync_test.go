package libp2ptransport

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/network"

	"entmoot/pkg/entmoot/keystore"
	"entmoot/pkg/entmoot/membership"
)

func mustSignCheckpoints(t *testing.T, group *membership.Group, by *keystore.Identity, count int) {
	t.Helper()
	for range count {
		if _, signed, err := group.SignCheckpoint(by, true); err != nil || !signed {
			t.Fatalf("sign checkpoint: signed=%t err=%v", signed, err)
		}
	}
}

// A peer serves only checkpoints above the caller's sequence, so a node on a
// branch of its own must ask from where the two branches part.
func TestPullFindsBackFromABranchOfItsOwn(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		shared, own, theirs   int
		ownDatedLater, follow bool
	}{
		{name: "one checkpoint each", own: 1, theirs: 1, follow: true},
		{name: "same length", shared: 2, own: 3, theirs: 3, follow: true},
		{name: "the group is further", shared: 1, own: 2, theirs: 5, follow: true},
		{name: "the group is several pages further", own: 1, theirs: 2*maxMembershipCheckpoints + 3, follow: true},
		{name: "a long branch of its own", shared: 1, own: 11, theirs: 12, follow: true},
		{name: "its own is later", shared: 1, own: 2, theirs: 2, ownDatedLater: true},
		{name: "its own is further", shared: 1, own: 4, theirs: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newMembershipSyncPair(t)
			client := p.adoptClient(t)
			mustSignCheckpoints(t, p.group, p.founder, tc.shared)
			for _, cp := range p.group.CheckpointsSince(0) {
				if _, err := client.ApplyCheckpoint(cp); err != nil {
					t.Fatal(err)
				}
			}
			if client.Canonical().ID != p.group.Canonical().ID {
				t.Fatal("fixture: the two do not start together")
			}
			// A checkpoint is dated at the newest record it folds in, so the
			// side that admits somebody has the later one.
			later, joiner := p.group, mustIdentity(t)
			if tc.ownDatedLater {
				later = client
			}
			time.Sleep(20 * time.Millisecond)
			if _, err := later.SignRecord(joiner, membership.Record{Kind: membership.KindJoin}); err != nil {
				t.Fatal(err)
			}
			mustSignCheckpoints(t, client, p.founder, tc.own)
			mustSignCheckpoints(t, p.group, p.founder, tc.theirs)
			want := client.Canonical()
			if tc.follow {
				want = p.group.Canonical()
			}

			_, _, complete, err := FetchMembership(p.ctx, p.clientHost, p.remote, client, p.clientMemberID)
			if err != nil || !complete {
				t.Fatalf("pull: complete %t, %v", complete, err)
			}
			if got := client.Canonical(); got.ID != want.ID {
				t.Fatalf("at checkpoint %d %s, want %d %s", got.Sequence, got.ID, want.Sequence, want.ID)
			}
		})
	}
}

// A node that knows the peer is on another branch and could not read it in must
// not count the pull as complete: it would go on to sign on its own branch.
func TestPullIsNotCompleteUntilTheOtherBranchIsRead(t *testing.T) {
	t.Run("the request for the branch fails", func(t *testing.T) {
		p := newMembershipSyncPair(t)
		client := p.adoptClient(t)
		mustSignCheckpoints(t, client, p.founder, 1)
		time.Sleep(20 * time.Millisecond)
		if _, err := p.group.SignRecord(mustIdentity(t), membership.Record{Kind: membership.KindJoin}); err != nil {
			t.Fatal(err)
		}
		mustSignCheckpoints(t, p.group, p.founder, 1)
		var asked atomic.Int64
		p.serverHost.SetStreamHandler(MembershipProtocol, func(stream network.Stream) {
			if asked.Add(1) == 2 {
				_ = stream.Reset()
				return
			}
			p.server.handleMembership(stream)
		})

		_, _, complete, err := FetchMembership(p.ctx, p.clientHost, p.remote, client, p.clientMemberID)
		if asked.Load() != 2 {
			t.Fatalf("fixture: asked %d times", asked.Load())
		}
		if complete || err == nil {
			t.Fatalf("pull: complete %t, %v; want a failed one", complete, err)
		}
		if _, _, complete, err := FetchMembership(p.ctx, p.clientHost, p.remote, client, p.clientMemberID); err != nil || !complete {
			t.Fatalf("next pull: complete %t, %v", complete, err)
		}
		if client.Canonical().ID != p.group.Canonical().ID {
			t.Fatal("the node did not move to the group's branch")
		}
	})
	t.Run("the branch is longer than one pull reads", func(t *testing.T) {
		p := newMembershipSyncPair(t)
		client := p.adoptClient(t)
		length := 2 * maxMembershipRounds * maxMembershipCheckpoints
		mustSignCheckpoints(t, client, p.founder, length)
		mustSignCheckpoints(t, p.group, p.founder, length+1)

		complete, err, pulls := false, error(nil), 0
		for ; !complete && pulls < 5; pulls++ {
			if _, _, complete, err = FetchMembership(p.ctx, p.clientHost, p.remote, client, p.clientMemberID); err != nil {
				t.Fatalf("pull %d: %v", pulls+1, err)
			}
			if moved := client.Canonical().ID == p.group.Canonical().ID; moved != complete {
				t.Fatalf("pull %d: complete %t, moved %t", pulls+1, complete, moved)
			}
		}
		if !complete || pulls < 2 {
			t.Fatalf("complete %t after %d pulls, want more than one", complete, pulls)
		}
	})
}

// A node whose own checkpoint covered a join that the group's branch does not
// must take that join after it moved over, in the same pull.
func TestPullTakesTheRecordsOfTheBranchItMovedTo(t *testing.T) {
	p := newMembershipSyncPair(t)
	client := p.adoptClient(t)
	mustSignCheckpoints(t, p.group, p.founder, 2)
	time.Sleep(20 * time.Millisecond)
	pending, folded := mustIdentity(t), mustIdentity(t)
	if _, err := p.group.SignRecord(pending, membership.Record{Kind: membership.KindJoin}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	if _, err := client.SignRecord(folded, membership.Record{Kind: membership.KindJoin}); err != nil {
		t.Fatal(err)
	}
	mustSignCheckpoints(t, client, p.founder, 1)
	if client.Canonical().Timestamp <= p.group.Canonical().Timestamp {
		t.Fatal("fixture: the node's own checkpoint does not cover the join")
	}

	if _, _, complete, err := FetchMembership(p.ctx, p.clientHost, p.remote, client, p.clientMemberID); err != nil || !complete {
		t.Fatalf("pull: complete %t, %v", complete, err)
	}
	if client.Canonical().ID != p.group.Canonical().ID {
		t.Fatal("the node did not move to the group's branch")
	}
	if !client.IsMemberID(*mustNode(t, pending).MemberID) {
		t.Fatal("the join that only counts on the group's branch is missing")
	}
}

// An admin that sealed before it knew of its demotion is refused by the others.
// Its node must come back to them, although its own checkpoint is the later one.
func TestPullBringsBackTheNodeOfADemotedAdmin(t *testing.T) {
	p := newMembershipSyncPair(t)
	policy := p.group.State().Policy
	demoted := policy.Clone()
	policy.Admins = append(policy.Admins, p.clientMemberID)
	if _, err := p.group.SignRecord(p.founder, membership.Record{Kind: membership.KindPolicy, Policy: &policy}); err != nil {
		t.Fatal(err)
	}
	mustSignCheckpoints(t, p.group, p.founder, 1)
	client, err := membership.Adopt(t.TempDir(), p.group.Canonical())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	time.Sleep(20 * time.Millisecond)
	if _, err := p.group.SignRecord(p.founder, membership.Record{Kind: membership.KindPolicy, Policy: &demoted}); err != nil {
		t.Fatal(err)
	}
	mustSignCheckpoints(t, p.group, p.founder, 1)
	time.Sleep(20 * time.Millisecond)
	if _, err := client.SignRecord(mustIdentity(t), membership.Record{Kind: membership.KindJoin}); err != nil {
		t.Fatal(err)
	}
	mustSignCheckpoints(t, client, p.member, 1)
	own, theirs := client.Canonical(), p.group.Canonical()
	if own.Sequence != theirs.Sequence || own.Timestamp <= theirs.Timestamp {
		t.Fatal("fixture: the admin's checkpoint is not the later sibling")
	}
	if _, err := p.group.ApplyCheckpoint(own); err == nil {
		t.Fatal("fixture: the group accepts the admin's checkpoint")
	}

	if _, _, complete, err := FetchMembership(p.ctx, p.clientHost, p.remote, client, p.clientMemberID); err != nil || !complete {
		t.Fatalf("pull: complete %t, %v", complete, err)
	}
	if client.Canonical().ID != theirs.ID {
		t.Fatal("the admin's node stayed on the checkpoint the others refuse")
	}
	if len(client.State().Policy.Admins) != 0 {
		t.Fatal("the demoted admin is still one on its own node")
	}
}

// A peer on a branch this node must refuse is not a peer that failed: the
// founder's daemon seals only after pulls that did not fail.
func TestPullFromARefusedBranchDoesNotFail(t *testing.T) {
	removed := mustIdentity(t)
	p := newMembershipSyncPair(t, removed)
	policy := p.group.State().Policy
	policy.Admins = append(policy.Admins, p.clientMemberID)
	if _, err := p.group.SignRecord(p.founder, membership.Record{Kind: membership.KindPolicy, Policy: &policy}); err != nil {
		t.Fatal(err)
	}
	mustSignCheckpoints(t, p.group, p.founder, 1)
	client, err := membership.Adopt(t.TempDir(), p.group.Canonical())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	time.Sleep(20 * time.Millisecond)
	if _, err := client.SignRecord(p.founder, membership.Record{Kind: membership.KindRemove, Subject: mustNode(t, removed)}); err != nil {
		t.Fatal(err)
	}
	mustSignCheckpoints(t, client, p.founder, 1)
	time.Sleep(20 * time.Millisecond)
	if _, err := p.group.SignRecord(mustIdentity(t), membership.Record{Kind: membership.KindJoin}); err != nil {
		t.Fatal(err)
	}
	mustSignCheckpoints(t, p.group, p.member, 1) // without the removal
	own, theirs := client.Canonical(), p.group.Canonical()
	if own.Sequence != theirs.Sequence || own.Timestamp >= theirs.Timestamp {
		t.Fatal("fixture: the refused checkpoint would not win if it were accepted")
	}

	_, _, complete, err := FetchMembership(p.ctx, p.clientHost, p.remote, client, p.clientMemberID)
	if err != nil || !complete {
		t.Fatalf("pull: complete %t, %v", complete, err)
	}
	if client.Canonical().ID != own.ID || client.HasCheckpoint(theirs.ID) {
		t.Fatal("the node took a checkpoint that drops the founder's removal")
	}
}
