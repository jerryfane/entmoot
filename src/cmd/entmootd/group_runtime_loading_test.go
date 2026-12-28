package main

import (
	"context"
	"testing"
	"time"

	libp2p "github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/peer"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/keystore"
	"entmoot/pkg/entmoot/membership"
	"entmoot/pkg/entmoot/store"
	"entmoot/pkg/entmoot/transport/libp2p"
)

// A node answers requests before it has loaded its groups. It must not tell a
// member of one that it is not a member: a browser stops for good on that.
func TestMemberIsNotRefusedWhileGroupsLoad(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	gid, root := daemonTestGroupID(0xac), t.TempDir()
	founder, _ := mustDaemonIdentity(t)
	member, _ := mustDaemonIdentity(t)
	stranger, _ := mustDaemonIdentity(t)
	policy := membership.DefaultPolicy()
	policy.JoinRule = membership.JoinRuleOpen
	mustCreateGroup(t, root, gid, founder, policy)
	group := mustOpenGroup(t, root, gid)
	if _, err := group.SignRecord(member, membership.Record{Kind: membership.KindJoin}); err != nil {
		t.Fatal(err)
	}
	mustCloseGroup(t, group)

	node, binding, err := libp2ptransport.NewHost(ctx, founder, libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	messages, err := store.OpenSQLite(root)
	if err != nil {
		t.Fatal(err)
	}
	defer messages.Close()
	runtime, err := newGroupRuntime(groupRuntimeConfig{
		Identity: founder, DataDir: root, Store: messages, Notify: newNotifyingStore(messages, nil),
		Host: node, Binding: binding, Mode: libp2ptransport.DirectConnectivity,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	ask := func(identity *keystore.Identity, gid entmoot.GroupID) libp2ptransport.SyncErrorCode {
		t.Helper()
		client, _, err := libp2ptransport.NewHost(ctx, identity, libp2p.NoListenAddrs)
		if err != nil {
			t.Fatal(err)
		}
		defer client.Close()
		response, err := libp2ptransport.RequestMembership(ctx, client, peer.AddrInfo{ID: node.ID(), Addrs: node.Addrs()},
			libp2ptransport.MembershipSyncRequest{Version: 1, RequestID: "standing", GroupID: gid})
		if err != nil && response.Error == "" {
			t.Fatal(err)
		}
		return response.Error
	}

	if code := ask(member, gid); code != libp2ptransport.SyncInternal {
		t.Fatalf("while the groups load, a member got %q", code)
	}
	if _, _, err := runtime.AddLocalGroup(ctx, gid); err != nil {
		t.Fatal(err)
	}
	runtime.markLoaded()
	if code := ask(member, gid); code != "" {
		t.Fatalf("a member got %q", code)
	}
	if code := ask(stranger, gid); code != libp2ptransport.SyncUnauthorized {
		t.Fatalf("a stranger got %q", code)
	}
	if code := ask(member, daemonTestGroupID(0x11)); code != libp2ptransport.SyncUnauthorized {
		t.Fatalf("for a group the node does not have, %q", code)
	}
}
