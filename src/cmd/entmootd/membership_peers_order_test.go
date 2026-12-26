package main

import (
	"context"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	multiaddr "github.com/multiformats/go-multiaddr"

	"entmoot/pkg/entmoot/keystore"
	"entmoot/pkg/entmoot/membership"
	libp2ptransport "entmoot/pkg/entmoot/transport/libp2p"
)

// A founder that knows addresses of more members than it asks per round, all
// of them gone, and is connected to one node that admitted a member: the next
// round must learn of that member.
func TestMembershipSyncAsksAConnectedNodePastMembersThatAreGone(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	founder, node := mustGoneMembersNode(t)
	gid := daemonTestGroupID(0x71)
	roots := []string{t.TempDir(), t.TempDir()}
	mustCreateOpenGroup(t, roots, gid, founder, node)

	founderRuntime, founderSession, founderHost := startTestRuntime(t, ctx, roots[0], founder, gid)
	defer founderHost.Close()
	defer founderRuntime.Close()
	for range 3 * maxMembershipSyncPeers {
		addGoneMember(t, founderRuntime, founderSession)
	}
	nodeRuntime, nodeSession, nodeHost := startTestRuntime(t, ctx, roots[1], node, gid)
	defer nodeHost.Close()
	defer nodeRuntime.Close()
	if err := founderHost.Connect(ctx, peer.AddrInfo{ID: nodeHost.ID(), Addrs: nodeHost.Addrs()}); err != nil {
		t.Fatal(err)
	}

	// a node behind NAT is connected without an address to dial
	founderHost.Peerstore().ClearAddrs(nodeHost.ID())

	joiner, joinerInfo := mustDaemonIdentity(t)
	if _, err := nodeSession.group.SignRecord(joiner, membership.Record{Kind: membership.KindJoin}); err != nil {
		t.Fatal(err)
	}
	founderRuntime.syncMembership(ctx, founderSession)
	if !founderSession.group.IsMemberID(*joinerInfo.MemberID) {
		t.Fatal("the founder did not learn of the member the connected node admitted")
	}
}

// Members it is not connected to are asked in turn, so each is reached within
// a few rounds however many are gone.
func TestMembershipSyncReachesEveryAddressableMemberInTurn(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	founder, _ := mustDaemonIdentity(t)
	gid := daemonTestGroupID(0x72)
	root := t.TempDir()
	mustCreateOpenGroup(t, []string{root}, gid, founder)
	runtime, session, host := startTestRuntime(t, ctx, root, founder, gid)
	defer host.Close()
	defer runtime.Close()
	members := 3*maxMembershipSyncPeers + 1
	for range members {
		addGoneMember(t, runtime, session)
	}
	asked := make(map[peer.ID]struct{})
	for range 4 {
		peers, turn := runtime.membershipPeersUpTo(session, maxMembershipSyncPeers, nil)
		session.peerTurn.Store(int64(turn))
		if len(peers) != maxMembershipSyncPeers {
			t.Fatalf("a round asks %d members, want %d", len(peers), maxMembershipSyncPeers)
		}
		for _, remote := range peers {
			asked[remote.ID] = struct{}{}
		}
	}
	if len(asked) != members {
		t.Fatalf("4 rounds asked %d of %d members", len(asked), members)
	}
}

// mustGoneMembersNode returns a founder and a node whose member ID sorts last
// among many, where a fixed order never gets to.
func mustGoneMembersNode(t *testing.T) (founder, node *keystore.Identity) {
	t.Helper()
	founder, _ = mustDaemonIdentity(t)
	for {
		identity, info := mustDaemonIdentity(t)
		if info.MemberID[0] >= 0xf8 {
			return founder, identity
		}
	}
}

// mustCreateOpenGroup writes the same open group, with members admitted, under
// every root.
func mustCreateOpenGroup(t *testing.T, roots []string, gid [32]byte, founder *keystore.Identity, members ...*keystore.Identity) {
	t.Helper()
	policy := membership.DefaultPolicy()
	policy.JoinRule = membership.JoinRuleOpen
	for _, root := range roots {
		mustCreateGroup(t, root, gid, founder, policy)
	}
	var records []membership.Record
	for i, root := range roots {
		group, err := membership.Open(root, gid)
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			for _, member := range members {
				record, err := group.SignRecord(member, membership.Record{Kind: membership.KindJoin})
				if err != nil {
					t.Fatal(err)
				}
				records = append(records, record)
			}
		} else {
			for _, record := range records {
				if _, err := group.Apply(record); err != nil {
					t.Fatal(err)
				}
			}
		}
		if err := group.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// addGoneMember admits a member whose address nobody answers at.
func addGoneMember(t *testing.T, runtime *groupRuntime, session *groupSession) {
	t.Helper()
	identity, _ := mustDaemonIdentity(t)
	if _, err := session.group.SignRecord(identity, membership.Record{Kind: membership.KindJoin}); err != nil {
		t.Fatal(err)
	}
	binding, err := libp2ptransport.BindingFromPublicKey(identity.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	runtime.host.Peerstore().AddAddr(binding.PeerID, multiaddr.StringCast("/ip4/127.0.0.1/tcp/1"), time.Hour)
}
