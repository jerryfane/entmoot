package main

import (
	"context"
	"encoding/json"
	"path/filepath"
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

// Plain `join` adds only the invited groups, so it must never act as if a group
// it did not add were unknown.
func TestDaemonThatExitsAfterLoadNeverCountsAsLoaded(t *testing.T) {
	gid, root := daemonTestGroupID(0xae), t.TempDir()
	founder, _ := mustDaemonIdentity(t)
	mustCreateGroup(t, root, gid, founder, membership.DefaultPolicy())
	identityPath := filepath.Join(root, "identity.json")
	if err := founder.Save(identityPath); err != nil {
		t.Fatal(err)
	}
	var runtime *groupRuntime
	code, _, stderr := captureCommandOutput(t, func() int {
		return runGroupDaemon(&globalFlags{data: root, identity: identityPath, p2pListen: stringListFlag{"/ip4/127.0.0.1/tcp/0"}}, groupDaemonOptions{
			command: "join", event: "joined", exitAfterLoad: true,
			loadGroups: func(ctx context.Context, loading *groupRuntime, _ groupDaemonLoadContext) ([]entmoot.GroupID, int, error) {
				runtime = loading
				_, _, err := loading.AddLocalGroup(ctx, gid)
				return []entmoot.GroupID{gid}, exitTransport, err
			},
		})
	})
	if code != exitOK {
		t.Fatalf("exit %d\n%s", code, stderr)
	}
	if runtime.loaded {
		t.Fatal("counts as loaded")
	}
}

// A node answers requests before it has loaded its groups, and while it closes
// them. It must not tell a member of one that it is not a member: a browser
// stops for good on that.
func TestMemberIsNotRefusedWhileGroupsLoadOrClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	gid, other, root := daemonTestGroupID(0xac), daemonTestGroupID(0xad), t.TempDir()
	founder, _ := mustDaemonIdentity(t)
	member, _ := mustDaemonIdentity(t)
	stranger, _ := mustDaemonIdentity(t)
	policy := membership.DefaultPolicy()
	policy.JoinRule = membership.JoinRuleOpen
	for _, id := range []entmoot.GroupID{gid, other} {
		mustCreateGroup(t, root, id, founder, policy)
		group := mustOpenGroup(t, root, id)
		if _, err := group.SignRecord(member, membership.Record{Kind: membership.KindJoin}); err != nil {
			t.Fatal(err)
		}
		mustCloseGroup(t, group)
	}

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
	askFeed := func(identity *keystore.Identity, gid entmoot.GroupID) libp2ptransport.SyncErrorCode {
		t.Helper()
		client, _, err := libp2ptransport.NewHost(ctx, identity, libp2p.NoListenAddrs)
		if err != nil {
			t.Fatal(err)
		}
		defer client.Close()
		if err := client.Connect(ctx, peer.AddrInfo{ID: node.ID(), Addrs: node.Addrs()}); err != nil {
			t.Fatal(err)
		}
		stream, err := client.NewStream(ctx, node.ID(), libp2ptransport.FeedProtocol)
		if err != nil {
			t.Fatal(err)
		}
		defer stream.Reset()
		_ = stream.SetDeadline(time.Now().Add(5 * time.Second))
		if err := json.NewEncoder(stream).Encode(libp2ptransport.FeedRequest{Version: 1, GroupID: gid, Topics: []string{"a"}}); err != nil {
			t.Fatal(err)
		}
		var frame libp2ptransport.FeedFrame
		if err := json.NewDecoder(stream).Decode(&frame); err != nil {
			t.Fatal(err)
		}
		return frame.Error
	}

	doors := map[string]func(*keystore.Identity, entmoot.GroupID) libp2ptransport.SyncErrorCode{"membership": ask, "feed": askFeed}
	for door, ask := range doors {
		if code := ask(member, gid); code != libp2ptransport.SyncInternal {
			t.Errorf("%s: while the groups load, a member got %q", door, code)
		}
	}
	for _, id := range []entmoot.GroupID{gid, other} {
		if _, _, err := runtime.AddLocalGroup(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	runtime.markLoaded()
	for door, ask := range doors {
		if code := ask(member, gid); code != "" {
			t.Errorf("%s: a member got %q", door, code)
		}
		if code := ask(stranger, gid); code != libp2ptransport.SyncUnauthorized {
			t.Errorf("%s: a stranger got %q", door, code)
		}
		if code := ask(member, daemonTestGroupID(0x11)); code != libp2ptransport.SyncUnauthorized {
			t.Errorf("%s: for a group the node does not have, %q", door, code)
		}
	}

	// Close cancels one session after the other. At the second, the first
	// group is gone from the feeds and the host still answers.
	closing := 0
	for _, id := range []entmoot.GroupID{gid, other} {
		session, _ := runtime.Get(id)
		cancelSession := session.cancel
		session.cancel = func() {
			closing++
			for door, ask := range doors {
				for _, asked := range []entmoot.GroupID{gid, other} {
					if code := ask(member, asked); code == libp2ptransport.SyncUnauthorized {
						t.Errorf("%s: while the node closes, a member got %q", door, code)
					}
				}
			}
			cancelSession()
		}
	}
	runtime.Close()
	if closing != 2 {
		t.Fatalf("asked while %d of 2 groups closed", closing)
	}
}
