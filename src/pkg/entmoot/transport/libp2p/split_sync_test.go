package libp2ptransport

import (
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/network"

	"entmoot/pkg/entmoot"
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
			mustCopyCheckpoints(t, p.group, client)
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
	t.Run("the branch cannot be stored", func(t *testing.T) {
		p := newMembershipSyncPair(t)
		dir := t.TempDir()
		client, err := membership.Adopt(dir, p.root)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = client.Close() })
		mustSignCheckpoints(t, client, p.founder, 1)
		time.Sleep(20 * time.Millisecond)
		if _, err := p.group.SignRecord(mustIdentity(t), membership.Record{Kind: membership.KindJoin}); err != nil {
			t.Fatal(err)
		}
		mustSignCheckpoints(t, p.group, p.founder, 1)
		db, err := sql.Open("sqlite", filepath.Join(dir, "groups", p.groupID.DirName(), "membership.sqlite"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		db.SetMaxOpenConns(1)
		var asked atomic.Int64
		p.serverHost.SetStreamHandler(MembershipProtocol, func(stream network.Stream) {
			if asked.Add(1) == 2 {
				if _, err := db.Exec("BEGIN IMMEDIATE"); err != nil {
					t.Errorf("fixture: lock the store: %v", err)
				}
			}
			p.server.handleMembership(stream)
		})

		_, _, complete, err := FetchMembership(p.ctx, p.clientHost, p.remote, client, p.clientMemberID)
		if complete || err == nil {
			t.Fatalf("pull: complete %t, %v; want a failed one", complete, err)
		}
		if _, err := db.Exec("ROLLBACK"); err != nil {
			t.Fatal(err)
		}
		if _, _, complete, err := FetchMembership(p.ctx, p.clientHost, p.remote, client, p.clientMemberID); err != nil || !complete {
			t.Fatalf("next pull: complete %t, %v", complete, err)
		}
		if client.Canonical().ID != p.group.Canonical().ID {
			t.Fatal("the node did not move to the group's branch")
		}
	})
}

// adoptUnmovable adopts the group in a store that can be told to refuse every
// move to another checkpoint, and nothing else.
func (p *membershipSyncPair) adoptUnmovable(t *testing.T) (client *membership.Group, refuse, allow func()) {
	t.Helper()
	dir := t.TempDir()
	client, err := membership.Adopt(dir, p.root)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	db, err := sql.Open("sqlite", filepath.Join(dir, "groups", p.groupID.DirName(), "membership.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	exec := func(statement string) func() {
		return func() {
			t.Helper()
			if _, err := db.Exec(statement); err != nil {
				t.Error(err) // not Fatal: also called while a request is served
			}
		}
	}
	return client, exec(`CREATE TRIGGER no_move BEFORE UPDATE OF canonical_id ON membership_meta
		BEGIN SELECT RAISE(ABORT, 'no move'); END;`), exec("DROP TRIGGER no_move")
}

// A checkpoint is stored before the move to it. If only the move fails, the node
// holds a checkpoint that nobody offers it again, so it must retry by itself.
func TestFailedMoveToTheOtherBranchIsRetried(t *testing.T) {
	for _, next := range []string{"pull", "sign"} {
		t.Run(next, func(t *testing.T) {
			p := newMembershipSyncPair(t)
			client, refuseMoves, allowMoves := p.adoptUnmovable(t)
			mustSignCheckpoints(t, client, p.founder, 1)
			time.Sleep(20 * time.Millisecond)
			if _, err := p.group.SignRecord(mustIdentity(t), membership.Record{Kind: membership.KindJoin}); err != nil {
				t.Fatal(err)
			}
			mustSignCheckpoints(t, p.group, p.founder, 1)
			theirs := p.group.Canonical().ID
			refuseMoves()

			for pull := range 2 {
				if _, _, _, err := FetchMembership(p.ctx, p.clientHost, p.remote, client, p.clientMemberID); err == nil {
					t.Fatalf("pull %d reports no error", pull+1)
				}
			}
			if !client.HasCheckpoint(theirs) || client.Canonical().ID == theirs {
				t.Fatal("fixture: the node should hold the checkpoint and not be on it")
			}
			// With no peer to ask, the pull still says that the store fails.
			p.serverHost.SetStreamHandler(MembershipProtocol, func(s network.Stream) { _ = s.Reset() })
			if _, _, _, err := FetchMembership(p.ctx, p.clientHost, p.remote, client, p.clientMemberID); err == nil || !strings.Contains(err.Error(), "no move") {
				t.Fatalf("pull from a peer that does not answer: %v, want the store's error too", err)
			}
			if err := p.server.Install(); err != nil {
				t.Fatal(err)
			}
			allowMoves()
			if next == "sign" {
				signed, ok, err := client.SignCheckpoint(p.founder, true)
				if err != nil || !ok || signed.Previous != theirs {
					t.Fatalf("signed %t on %s, %v; want on %s", ok, signed.Previous, err, theirs)
				}
				return
			}
			if _, _, complete, err := FetchMembership(p.ctx, p.clientHost, p.remote, client, p.clientMemberID); err != nil || !complete {
				t.Fatalf("next pull: complete %t, %v", complete, err)
			}
			if client.Canonical().ID != theirs {
				t.Fatal("the node did not move to the group's branch")
			}
		})
	}
}

// A node that cannot move to a checkpoint can still store records, so it must
// go on asking: otherwise it never learns that a member was removed, or itself.
func TestPullLearnsOfARemovalWhileTheMoveFails(t *testing.T) {
	for _, itself := range []bool{false, true} {
		name := "another member"
		if itself {
			name = "this node"
		}
		t.Run(name, func(t *testing.T) {
			other := mustIdentity(t)
			p := newMembershipSyncPair(t, other)
			client, refuseMoves, _ := p.adoptUnmovable(t)
			if _, _, _, err := FetchMembership(p.ctx, p.clientHost, p.remote, client, p.clientMemberID); err != nil {
				t.Fatal(err)
			}
			removed := other
			if itself {
				removed = p.member
			}
			binding, err := BindingFromPublicKey(removed.PublicKey)
			if err != nil {
				t.Fatal(err)
			}
			if !client.IsMemberID(binding.MemberID) {
				t.Fatal("fixture: not a member before the removal")
			}
			refuseMoves()
			mustSignCheckpoints(t, p.group, p.founder, 1)
			if _, _, _, err := FetchMembership(p.ctx, p.clientHost, p.remote, client, p.clientMemberID); err == nil {
				t.Fatal("fixture: the move did not fail")
			}
			if _, err := p.group.SignRecord(p.founder, membership.Record{
				Kind: membership.KindRemove, Subject: mustNode(t, removed),
			}); err != nil {
				t.Fatal(err)
			}

			_, records, _, err := FetchMembership(p.ctx, p.clientHost, p.remote, client, p.clientMemberID)
			if err == nil || errors.Is(err, ErrRemoved) != itself {
				t.Fatalf("pull after the removal: %v", err)
			}
			if records != 1 || client.IsMemberID(binding.MemberID) {
				t.Fatalf("applied %d records, still a member: %t", records, client.IsMemberID(binding.MemberID))
			}
		})
	}
}

// A move that failed is no fault of a pull that makes it after all. The store
// recovers here while a request of the pull is under way.
func TestPullForgetsAFailedMoveItMadeAfterAll(t *testing.T) {
	for _, tc := range []struct {
		name     string
		owed     bool // whether the move failed in an earlier pull
		new      int  // checkpoints the peer signs before this pull
		recovers int64
	}{
		{"owed from an earlier pull", true, 1, 1},
		{"failed in the same pull", false, maxMembershipCheckpoints + 2, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newMembershipSyncPair(t)
			client, refuseMoves, allowMoves := p.adoptUnmovable(t)
			refuseMoves()
			if tc.owed {
				mustSignCheckpoints(t, p.group, p.founder, 1)
				if _, _, _, err := FetchMembership(p.ctx, p.clientHost, p.remote, client, p.clientMemberID); err == nil {
					t.Fatal("fixture: the move did not fail")
				}
			}
			mustSignCheckpoints(t, p.group, p.founder, tc.new)
			var asked atomic.Int64
			p.serverHost.SetStreamHandler(MembershipProtocol, func(stream network.Stream) {
				if asked.Add(1) == tc.recovers {
					allowMoves()
				}
				p.server.handleMembership(stream)
			})

			_, _, complete, err := FetchMembership(p.ctx, p.clientHost, p.remote, client, p.clientMemberID)
			if asked.Load() < tc.recovers {
				t.Fatalf("fixture: asked %d times", asked.Load())
			}
			if err != nil || !complete || client.Canonical().ID != p.group.Canonical().ID {
				t.Fatalf("pull: complete %t, %v, moved %t", complete, err, client.Canonical().ID == p.group.Canonical().ID)
			}
		})
	}
}

// A checkpoint of the node's own can cover records that the group's branch has
// not folded in. If the owed move is made only after the peer answered, the node
// refused those records, so the pull must ask again before it counts as
// complete, also when a parallel pull made the move between two pages.
func TestPullAsksAgainAfterALateMove(t *testing.T) {
	for _, tc := range []struct {
		name     string
		late     int // records the node's own checkpoint covers
		recovers int64
		parallel bool // whether another pull makes the move
	}{
		{"by this pull", 1, 1, false},
		{"by a parallel pull between two pages", maxMembershipRecords + 8, 2, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			join := func(group *membership.Group) entmoot.MemberID {
				t.Helper()
				identity := mustIdentity(t)
				if _, err := group.SignRecord(identity, membership.Record{Kind: membership.KindJoin}); err != nil {
					t.Fatal(err)
				}
				binding, err := BindingFromPublicKey(identity.PublicKey)
				if err != nil {
					t.Fatal(err)
				}
				return binding.MemberID
			}
			p := newMembershipSyncPair(t)
			client, refuseMoves, allowMoves := p.adoptUnmovable(t)
			time.Sleep(20 * time.Millisecond)
			join(p.group)
			mustSignCheckpoints(t, p.group, p.founder, 2)
			time.Sleep(20 * time.Millisecond)
			late := make([]entmoot.MemberID, tc.late)
			for i := range late {
				late[i] = join(p.group)
			}
			time.Sleep(20 * time.Millisecond)
			join(client)
			mustSignCheckpoints(t, client, p.founder, 1)
			missing := func() (n int) {
				for _, id := range late {
					if !client.IsMemberID(id) {
						n++
					}
				}
				return n
			}
			refuseMoves()
			if _, _, _, err := FetchMembership(p.ctx, p.clientHost, p.remote, client, p.clientMemberID); err == nil {
				t.Fatal("fixture: the move did not fail")
			}
			if n := missing(); n != tc.late {
				t.Fatalf("fixture: the node's own checkpoint covers %d of %d records", n, tc.late)
			}
			var asked atomic.Int64
			p.serverHost.SetStreamHandler(MembershipProtocol, func(stream network.Stream) {
				if asked.Add(1) == tc.recovers {
					allowMoves()
					if tc.parallel {
						if err := client.Settle(); err != nil {
							t.Errorf("fixture: %v", err)
						}
					}
				}
				p.server.handleMembership(stream)
			})

			_, _, complete, err := FetchMembership(p.ctx, p.clientHost, p.remote, client, p.clientMemberID)
			if err != nil || !complete || client.Canonical().ID != p.group.Canonical().ID {
				t.Fatalf("pull: complete %t, %v, moved %t", complete, err, client.Canonical().ID == p.group.Canonical().ID)
			}
			if n := missing(); n != 0 {
				t.Fatalf("the pull counts as complete without %d of %d records", n, tc.late)
			}
		})
	}
}

// Several pulls run on one group. A checkpoint that another pull stored, but
// could not move to, is nothing new to this one, which must still report it.
func TestPullReportsAMoveOwedByAParallelPull(t *testing.T) {
	p := newMembershipSyncPair(t)
	client, refuseMoves, _ := p.adoptUnmovable(t)
	mustSignCheckpoints(t, p.group, p.founder, 1)
	var asked atomic.Int64
	p.serverHost.SetStreamHandler(MembershipProtocol, func(stream network.Stream) {
		if asked.Add(1) == 1 {
			refuseMoves()
			if _, _, _, err := FetchMembership(p.ctx, p.clientHost, p.remote, client, p.clientMemberID); err == nil {
				t.Error("fixture: the move did not fail in the other pull")
			}
		}
		p.server.handleMembership(stream)
	})

	_, _, _, err := FetchMembership(p.ctx, p.clientHost, p.remote, client, p.clientMemberID)
	if client.Canonical().ID == p.group.Canonical().ID {
		t.Fatal("fixture: the node moved")
	}
	if err == nil {
		t.Fatal("the pull reports no error")
	}
}

// The peer's branch may grow while it is read in. If a request for the rest
// fails and the same pull then gets it anyway, the pull did not fail.
func TestLookupErrorIsForgottenOnceTheBranchIsRead(t *testing.T) {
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
		switch asked.Add(1) {
		case 2:
			for range maxMembershipCheckpoints + 1 {
				if _, _, err := p.group.SignCheckpoint(p.founder, true); err != nil {
					t.Errorf("fixture: %v", err)
				}
			}
		case 3:
			_ = stream.Reset()
			return
		}
		p.server.handleMembership(stream)
	})

	_, _, complete, err := FetchMembership(p.ctx, p.clientHost, p.remote, client, p.clientMemberID)
	if asked.Load() < 4 {
		t.Fatalf("fixture: asked %d times", asked.Load())
	}
	if err != nil || !complete || client.Canonical().ID != p.group.Canonical().ID {
		t.Fatalf("pull: complete %t, %v, moved %t", complete, err, client.Canonical().ID == p.group.Canonical().ID)
	}
}

// The same, but the node's own branch is longer than what it got before the
// request failed. It knows of more and does not have it, so the pull failed.
func TestLookupErrorCountsWhileTheRestIsUnread(t *testing.T) {
	const own = 3 * maxMembershipCheckpoints
	p := newMembershipSyncPair(t)
	client := p.adoptClient(t)
	mustSignCheckpoints(t, client, p.founder, own)
	time.Sleep(20 * time.Millisecond)
	if _, err := p.group.SignRecord(mustIdentity(t), membership.Record{Kind: membership.KindJoin}); err != nil {
		t.Fatal(err)
	}
	mustSignCheckpoints(t, p.group, p.founder, 1)
	named := p.group.Canonical().ID
	var asked atomic.Int64
	p.serverHost.SetStreamHandler(MembershipProtocol, func(stream network.Stream) {
		switch asked.Add(1) {
		case 2:
			for range 2 * own {
				if _, _, err := p.group.SignCheckpoint(p.founder, true); err != nil {
					t.Errorf("fixture: %v", err)
				}
			}
		case 3:
			_ = stream.Reset()
			return
		}
		p.server.handleMembership(stream)
	})

	_, _, complete, err := FetchMembership(p.ctx, p.clientHost, p.remote, client, p.clientMemberID)
	if !client.HasCheckpoint(named) || client.HasCheckpoint(p.group.Canonical().ID) {
		t.Fatal("fixture: the node should hold the start of the branch only")
	}
	if err == nil || complete {
		t.Fatalf("pull: complete %t, %v; want a failed one", complete, err)
	}
	if _, _, complete, err := FetchMembership(p.ctx, p.clientHost, p.remote, client, p.clientMemberID); err != nil || !complete {
		t.Fatalf("next pull: complete %t, %v", complete, err)
	}
	if client.Canonical().ID != p.group.Canonical().ID {
		t.Fatal("the node did not move to the group's branch")
	}
}

// A branch longer than one pull reads: every pull must go on where the last one
// stopped, also when the peer serves this node's own branch along with it.
func TestPullsReadInALongBranch(t *testing.T) {
	for _, tc := range []struct {
		name          string
		shared, own   int
		peerHoldsBoth bool
	}{
		{name: "the peer holds its own", own: 2 * maxMembershipRounds * maxMembershipCheckpoints},
		{name: "the peer holds both", shared: 100, own: 130, peerHoldsBoth: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newMembershipSyncPair(t)
			client := p.adoptClient(t)
			mustSignCheckpoints(t, p.group, p.founder, tc.shared)
			mustCopyCheckpoints(t, p.group, client)
			// Without a record of its own, the peer would sign the same ones.
			time.Sleep(20 * time.Millisecond)
			if _, err := p.group.SignRecord(mustIdentity(t), membership.Record{Kind: membership.KindJoin}); err != nil {
				t.Fatal(err)
			}
			mustSignCheckpoints(t, client, p.founder, tc.own)
			mustSignCheckpoints(t, p.group, p.founder, tc.own+1)
			want := p.group.Canonical().ID
			if p.group.HasCheckpoint(client.Canonical().ID) {
				t.Fatal("fixture: the two are on one branch")
			}
			if tc.peerHoldsBoth {
				mustCopyCheckpoints(t, client, p.group)
			}
			if p.group.Canonical().ID != want {
				t.Fatal("fixture: the peer left its branch")
			}

			complete, pulls := false, 0
			for ; !complete; pulls++ {
				var adopted int
				var err error
				adopted, _, complete, err = FetchMembership(p.ctx, p.clientHost, p.remote, client, p.clientMemberID)
				if err != nil || adopted == 0 {
					t.Fatalf("pull %d: adopted %d, %v", pulls+1, adopted, err)
				}
				if moved := client.Canonical().ID == want; moved != complete {
					t.Fatalf("pull %d: complete %t, moved %t", pulls+1, complete, moved)
				}
			}
			if pulls < 2 {
				t.Fatal("fixture: one pull was enough")
			}
		})
	}
}

func mustCopyCheckpoints(t *testing.T, from, to *membership.Group) {
	t.Helper()
	for _, cp := range from.CheckpointsSince(0) {
		if _, err := to.ApplyCheckpoint(cp); err != nil {
			t.Fatal(err)
		}
	}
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
