package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/host"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/ipc"
	"entmoot/pkg/entmoot/keystore"
	"entmoot/pkg/entmoot/membership"
	entpolicy "entmoot/pkg/entmoot/policy"
	"entmoot/pkg/entmoot/signing"
	"entmoot/pkg/entmoot/store"
	libp2ptransport "entmoot/pkg/entmoot/transport/libp2p"
)

// Unlike the command's acknowledgement-only fixture, this runs the actual IPC
// signer and live session. A successful report must already be enforceable.
func TestGroupRuntimeFounderPolicyCLISetAndClear(t *testing.T) {
	ctx := withTestContext(t)
	root, err := os.MkdirTemp("/tmp", "entmoot-policy-runtime-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	founder, _ := mustDaemonIdentity(t)
	gid := daemonTestGroupID(0xb1)
	mustCreateGroup(t, root, gid, founder, membership.DefaultPolicy())
	node := startPolicyRuntimeNode(t, ctx, root, founder, gid)
	listener, err := net.Listen("unix", controlSocketPath(root))
	if err != nil {
		t.Fatal(err)
	}
	server := &ipcServer{
		memberID: node.runtime.binding.MemberID, peerID: node.host.ID().String(),
		identity: founder, dataDir: root, runtime: node.runtime,
		store: node.runtime.store, notify: node.runtime.notify,
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		server.acceptLoop(ctx, listener)
	}()
	t.Cleanup(func() { _ = listener.Close(); <-done })

	p := restrictiveRuntimePolicy()
	policyPath := root + "/restrictive.json"
	raw, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(policyPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	gf := &globalFlags{data: root}
	var sequence uint64
	for _, operation := range []string{"set", "clear"} {
		args := []string{operation, "-group", gid.String(), "--json"}
		if operation == "set" {
			args = append(args, "-file", policyPath)
		}
		code, stdout, stderr := captureCommandOutput(t, func() int { return cmdGroupPolicy(gf, args) })
		if code != exitOK || stderr != "" {
			t.Fatalf("%s code/stderr = %d/%q", operation, code, stderr)
		}
		var report groupPolicyReport
		if err := json.Unmarshal([]byte(stdout), &report); err != nil {
			t.Fatalf("%s report: %v: %s", operation, err, stdout)
		}
		if !report.Published || !report.RuntimeAppliedKnown || report.RuntimeApplied == nil || !*report.RuntimeApplied || report.Sequence <= sequence {
			t.Fatalf("%s report does not confirm a newer applied policy: %+v", operation, report)
		}
		sequence = report.Sequence
		var expected *entpolicy.Policy
		if operation == "set" {
			expected = &p
		}
		assertRuntimePolicy(t, ctx, node, sequence, expected)
		messages, err := node.runtime.store.Range(ctx, gid, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		found := false
		for _, message := range messages {
			update, err := entpolicy.ParseUpdate(message.Content)
			if err == nil && update.Sequence == sequence {
				found = true
			}
		}
		if !found {
			t.Fatalf("%s returned success without a durable policy message", operation)
		}
		assertRuntimeContentPolicy(t, ctx, node, operation == "set", operation)
		if operation == "set" {
			// Exhaust the ordinary author's burst as well as imposing a size
			// limit smaller than the clear payload. Neither may trap the founder.
			first := node.message(t, ctx, []string{"chat"}, []byte("a"))
			if _, err := node.session.live.Publish(ctx, first); err != nil {
				t.Fatalf("first ordinary message: %v", err)
			}
			second := node.message(t, ctx, []string{"chat"}, []byte("b"))
			if _, err := node.session.live.Publish(ctx, second); err == nil {
				t.Fatal("ordinary author burst was not enforced")
			}
		}
	}
}

func TestGroupRuntimeFounderPolicyLivePeer(t *testing.T) {
	ctx := withTestContext(t)
	founder, member := policyRuntimePair(t, ctx, daemonTestGroupID(0xb2))
	// Hold both catch-up gates before connecting: this test must receive via
	// live gossip, not be rescued by startup or periodic history sync.
	founder.session.catchup.Lock()
	defer founder.session.catchup.Unlock()
	member.session.catchup.Lock()
	defer member.session.catchup.Unlock()
	connectBothWays(t, ctx, founder.host, member.host)
	waitPolicyLiveLink(t, ctx, founder, member)
	p := restrictiveRuntimePolicy()
	for i, policy := range []*entpolicy.Policy{&p, nil} {
		sequence := uint64(i + 1)
		message := founder.policyMessage(t, ctx, entpolicy.NewUpdate(founder.session.groupID, policy, time.Now().UnixMilli(), sequence))
		if _, err := founder.session.live.Publish(ctx, message); err != nil {
			t.Fatalf("publish policy sequence %d: %v", sequence, err)
		}
		waitPolicyMessage(t, ctx, member, message, false)
		assertRuntimePolicy(t, ctx, member, sequence, policy)
		assertRuntimeContentPolicy(t, ctx, member, policy != nil, fmt.Sprint(sequence))
	}
	stale := founder.policyMessage(t, ctx, entpolicy.NewUpdate(founder.session.groupID, &p, time.Now().UnixMilli()+1, 1))
	if _, err := founder.session.live.Publish(ctx, stale); err != nil {
		t.Fatalf("publish stale signed history: %v", err)
	}
	assertRuntimePolicy(t, ctx, founder, 2, nil)
	waitPolicyMessage(t, ctx, member, stale, false)
	assertRuntimePolicy(t, ctx, member, 2, nil)
}

func TestGroupRuntimeFounderPolicyOfflineHistory(t *testing.T) {
	ctx := withTestContext(t)
	founder, member := policyRuntimePair(t, ctx, daemonTestGroupID(0xb3))
	p := restrictiveRuntimePolicy()
	// Seed the keeper's durable history without broadcasting, as if it had
	// accepted these publications before the receiver connected.
	for i, policy := range []*entpolicy.Policy{&p, nil, &p} {
		sequence := uint64(i + 1)
		if i == 2 {
			sequence = 1 // newer timestamp, older sequence must not roll back clear
		}
		message := founder.policyMessage(t, ctx, entpolicy.NewUpdate(founder.session.groupID, policy, time.Now().UnixMilli()+int64(i), sequence))
		if _, err := founder.runtime.store.Put(ctx, founder.session.groupID, message); err != nil {
			t.Fatalf("store offline policy: %v", err)
		}
		if i == 0 {
			connectBothWays(t, ctx, founder.host, member.host)
		}
		waitPolicyMessage(t, ctx, member, message, true)
		if i == 0 {
			assertRuntimePolicy(t, ctx, member, 1, &p)
			assertRuntimeContentPolicy(t, ctx, member, true, "history-set")
		} else {
			assertRuntimePolicy(t, ctx, member, 2, nil)
			assertRuntimeContentPolicy(t, ctx, member, false, fmt.Sprintf("history-%d", i))
		}
	}
}

// The policy a group is created with belongs to the group, so a member that
// joins later must get it, although nobody ran `group policy set`.
func TestMemberGetsThePolicyTheGroupWasCreatedWith(t *testing.T) {
	p := restrictiveRuntimePolicy()
	for name, create := range map[string]func(*testing.T, context.Context, string, *keystore.Identity, entmoot.NodeInfo) entmoot.GroupID{
		"command line": func(t *testing.T, ctx context.Context, root string, founder *keystore.Identity, info entmoot.NodeInfo) entmoot.GroupID {
			gid := daemonTestGroupID(0xb9)
			if _, _, err := createGroupLocalState(ctx, groupCreateLocalStateInput{
				DataDir: root, Identity: founder, FounderMember: info.MemberID, FounderPeerID: info.PeerID,
				GroupID: gid, Name: "policy", Visibility: groupVisibilityPrivate, JoinMode: groupJoinModeInviteOnly, Policy: &p,
			}); err != nil {
				t.Fatal(err)
			}
			return gid
		},
		// The first try fails after the policy was written and is undone.
		"ESP, second try": func(t *testing.T, ctx context.Context, root string, founder *keystore.Identity, _ entmoot.NodeInfo) entmoot.GroupID {
			payload, err := json.Marshal(map[string]any{"name": "policy", "policy": p})
			if err != nil {
				t.Fatal(err)
			}
			req := testGroupCreateRequest("req-policy")
			req.Payload, req.CreatedAtMS = payload, time.Now().UnixMilli()
			for _, joinOK := range []bool{false, true} {
				sock := testUnixSocketPath(t)
				stop := serveESPGroupCreateIPC(t, sock, founder.PublicKey, joinOK)
				exec := espOperationExecutor{dataDir: root, identity: founder, socketPath: sock, timeout: time.Second}
				_, err := exec.ExecuteSignRequest(ctx, req, nil)
				stop()
				if (err == nil) != joinOK {
					t.Fatalf("group_create with joinOK=%v: %v", joinOK, err)
				}
			}
			gid, err := groupIDForCreateRequest(req)
			if err != nil {
				t.Fatal(err)
			}
			return gid
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := withTestContext(t)
			founderIdentity, founderInfo := mustDaemonIdentity(t)
			root := t.TempDir()
			gid := create(t, ctx, root, founderIdentity, founderInfo)
			founder, member := startPolicyRuntimePair(t, ctx, root, founderIdentity, gid)
			assertRuntimeContentPolicy(t, ctx, founder, true, "founder")
			assertRuntimeContentPolicy(t, ctx, member, false, "before-history")
			connectBothWays(t, ctx, founder.host, member.host)
			for {
				member.runtime.catchUp(ctx, member.session)
				if _, configured, err := member.runtime.policyStore.Get(ctx, gid); err != nil {
					t.Fatal(err)
				} else if configured {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal("the member never got the policy the group was created with")
				case <-time.After(20 * time.Millisecond):
				}
			}
			assertRuntimeContentPolicy(t, ctx, member, true, "from-create")
		})
	}
}

func TestGroupRuntimePolicyHistorySkipsInvalidUpdates(t *testing.T) {
	ctx := withTestContext(t)
	founder, member := policyRuntimePair(t, ctx, daemonTestGroupID(0xb6))
	gid := founder.session.groupID
	p := entpolicy.Standard()
	invalid := []entmoot.Message{
		member.policyMessage(t, ctx, entpolicy.NewUpdate(gid, &p, time.Now().UnixMilli(), 100)),
		founder.message(t, ctx, []string{entpolicy.UpdateTopic}, []byte("{")),
		founder.policyMessage(t, ctx, entpolicy.NewUpdate(daemonTestGroupID(0xb7), &p, time.Now().UnixMilli(), 101)),
	}
	// Older daemons accepted these signed messages as ordinary content.
	for _, message := range invalid {
		if _, err := founder.runtime.store.Put(ctx, gid, message); err != nil {
			t.Fatal(err)
		}
	}
	valid := founder.policyMessage(t, ctx, entpolicy.NewUpdate(gid, &p, time.Now().UnixMilli(), 1))
	if _, err := founder.runtime.store.Put(ctx, gid, valid); err != nil {
		t.Fatal(err)
	}
	chat := founder.message(t, ctx, []string{"chat"}, []byte("history after invalid policy"))
	if _, err := founder.runtime.store.Put(ctx, gid, chat); err != nil {
		t.Fatal(err)
	}
	connectBothWays(t, ctx, founder.host, member.host)
	waitPolicyMessage(t, ctx, member, valid, true)
	if held, err := member.runtime.store.Has(ctx, gid, chat.ID); err != nil || !held {
		t.Fatalf("ordinary history missing after invalid updates: held=%v err=%v", held, err)
	}
	assertRuntimePolicy(t, ctx, member, 1, &p)
	for _, message := range invalid {
		held, err := member.runtime.store.Has(ctx, gid, message.ID)
		if err != nil || held {
			t.Fatalf("invalid history stored=%v err=%v", held, err)
		}
	}
}

func TestGroupRuntimePolicyRejectsUnauthorizedAndInvalidUpdates(t *testing.T) {
	ctx := withTestContext(t)
	founder, member := policyRuntimePair(t, ctx, daemonTestGroupID(0xb4))
	gid := founder.session.groupID
	p := restrictiveRuntimePolicy()
	invalid := p
	invalid.MaxMessageBytes = -1
	cases := []struct {
		name   string
		author *policyRuntimeNode
		update entpolicy.Update
	}{
		{"nonfounder", member, entpolicy.NewUpdate(gid, &p, time.Now().UnixMilli(), 100)},
		{"wrong-payload-group", founder, entpolicy.NewUpdate(daemonTestGroupID(0xf4), &p, time.Now().UnixMilli(), 100)},
		{"invalid-policy", founder, entpolicy.NewUpdate(gid, &invalid, time.Now().UnixMilli(), 100)},
		{"malformed-json", founder, entpolicy.NewUpdate(gid, &p, time.Now().UnixMilli(), 100)},
		{"invalid-signature", founder, entpolicy.NewUpdate(gid, &p, time.Now().UnixMilli(), 100)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			message := tc.author.policyMessage(t, ctx, tc.update)
			switch tc.name {
			case "malformed-json":
				message = tc.author.message(t, ctx, []string{entpolicy.UpdateTopic}, []byte("{"))
			case "invalid-signature":
				message.Signature[0] ^= 1
			}
			if _, err := tc.author.session.live.Publish(ctx, message); err == nil {
				t.Fatal("invalid policy publish succeeded")
			}
			// The live validator must refuse it before relaying, not only
			// when the store applies it: under a commit window it relays
			// first. (It verifies signatures before this check.)
			if tc.name != "invalid-signature" {
				if err := founder.runtime.authorizeLive(founder.session.group, gid)(message); err == nil {
					t.Fatal("live validator would relay an invalid policy update")
				}
			}
			// Also exercise the receiving node's authenticated ingestion path;
			// this must check founder authority independently of the sender.
			if _, err := founder.session.live.StoreForHistory(ctx, message); err == nil {
				t.Fatal("invalid policy accepted from another member")
			}
			for _, node := range []*policyRuntimeNode{founder, member} {
				if held, err := node.runtime.store.Has(ctx, gid, message.ID); err != nil || held {
					t.Fatalf("rejected policy stored: held=%v err=%v", held, err)
				}
				assertRuntimePolicy(t, ctx, node, 0, nil)
			}
		})
	}
	valid := founder.policyMessage(t, ctx, entpolicy.NewUpdate(gid, &p, time.Now().UnixMilli(), 1))
	if _, err := founder.session.live.Publish(ctx, valid); err != nil {
		t.Fatal(err)
	}
	assertRuntimePolicy(t, ctx, founder, 1, &p)
}

func TestGroupRuntimeFounderPolicyRestartReplay(t *testing.T) {
	ctx := withTestContext(t)
	root := t.TempDir()
	gid := daemonTestGroupID(0xb5)
	founder, founderInfo := mustDaemonIdentity(t)
	member, memberInfo := mustDaemonIdentity(t)
	mustCreateGroup(t, root, gid, founder, membership.DefaultPolicy())
	group := mustOpenGroup(t, root, gid)
	mustJoinWithInvite(t, group, member, mustDaemonInvite(t, group, founder, memberInfo, 1))
	head := group.Canonical().ID
	mustCloseGroup(t, group)
	p := restrictiveRuntimePolicy()
	invalid := p
	invalid.MessageRatePerAuthor = "not-a-rate"
	// Reproduce an old daemon's durable log with no derived policy state.
	// Timestamp order deliberately disagrees with policy sequence order.
	messages, err := store.OpenSQLite(root)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = messages.Close() })
	now := time.Now().UnixMilli()
	for i, item := range []struct {
		identity *keystore.Identity
		author   entmoot.NodeInfo
		update   entpolicy.Update
	}{
		{founder, founderInfo, entpolicy.NewUpdate(gid, &p, now, 2)},
		{founder, founderInfo, entpolicy.NewUpdate(gid, nil, now+1, 1)},
		{member, memberInfo, entpolicy.NewUpdate(gid, nil, now+2, 100)},
		{founder, founderInfo, entpolicy.NewUpdate(daemonTestGroupID(0xf5), nil, now+3, 101)},
		{founder, founderInfo, entpolicy.NewUpdate(gid, &invalid, now+4, 102)},
		{founder, founderInfo, entpolicy.NewUpdate(gid, nil, now+5, 103)},
	} {
		raw, err := json.Marshal(item.update)
		if err != nil {
			t.Fatal(err)
		}
		message := entmoot.Message{
			Version: 2, GroupID: gid, Author: item.author, Timestamp: now + int64(i),
			RosterHead: &head, Topics: []string{entpolicy.UpdateTopic}, Content: raw,
		}
		signer, err := signing.NewLocalSigner(item.author, item.identity)
		if err != nil {
			t.Fatal(err)
		}
		message, err = signing.SignMessage(ctx, signer, message)
		if err != nil {
			t.Fatal(err)
		}
		if item.update.Sequence == 103 {
			message.Signature[0] ^= 1 // a forged high sequence must not poison replay
		}
		if _, err := messages.Put(ctx, gid, message); err != nil {
			t.Fatal(err)
		}
	}
	// Push the authoritative update beyond the first history page. These
	// newer messages carry an older policy sequence and must not win.
	signer, err := signing.NewLocalSigner(founderInfo, founder)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 130; i++ {
		raw, err := json.Marshal(entpolicy.NewUpdate(gid, nil, now+int64(i)+10, 1))
		if err != nil {
			t.Fatal(err)
		}
		message, err := signing.SignMessage(ctx, signer, entmoot.Message{
			Version: 2, GroupID: gid, Author: founderInfo, Timestamp: now + int64(i) + 10,
			RosterHead: &head, Topics: []string{entpolicy.UpdateTopic}, Content: raw,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := messages.Put(ctx, gid, message); err != nil {
			t.Fatal(err)
		}
	}
	if err := messages.Close(); err != nil {
		t.Fatal(err)
	}
	node := startPolicyRuntimeNode(t, ctx, root, founder, gid)
	assertRuntimePolicy(t, ctx, node, 2, &p)
	assertRuntimeContentPolicy(t, ctx, node, true, "replayed-set")
	clear := node.policyMessage(t, ctx, entpolicy.NewUpdate(gid, nil, now+5, 3))
	if _, err := node.session.live.Publish(ctx, clear); err != nil {
		t.Fatalf("clear replayed restriction: %v", err)
	}
	node.runtime.Close()
	if err := node.host.Close(); err != nil {
		t.Fatal(err)
	}
	// Discard the derived cache so the second start has to replay the clear,
	// rather than merely loading the state written before shutdown.
	if err := os.Remove(node.runtime.policyStore.Path()); err != nil {
		t.Fatal(err)
	}
	restarted := startPolicyRuntimeNode(t, ctx, root, founder, gid)
	assertRuntimePolicy(t, ctx, restarted, 3, nil)
	assertRuntimeContentPolicy(t, ctx, restarted, false, "replayed-clear")
}

// Two updates of the founder can carry the same sequence. Whatever order they
// arrive in, and also after a restart, every node must end with the same one.
func TestGroupRuntimeSameSequencePoliciesConverge(t *testing.T) {
	// The replay reads messages by date, so the winner must come once before
	// and once after the other update.
	t.Run("winner has the earlier date", func(t *testing.T) { testSameSequencePoliciesConverge(t, -1) })
	t.Run("winner has the later date", func(t *testing.T) { testSameSequencePoliciesConverge(t, 1) })
}

func testSameSequencePoliciesConverge(t *testing.T, winnerStepMS int64) {
	ctx := withTestContext(t)
	root := t.TempDir()
	gid := daemonTestGroupID(0xbb)
	founder, founderInfo := mustDaemonIdentity(t)
	mustCreateGroup(t, root, gid, founder, membership.DefaultPolicy())
	group := mustOpenGroup(t, root, gid)
	head := group.Canonical().ID
	mustCloseGroup(t, group)
	p := restrictiveRuntimePolicy()
	now := time.Now().UnixMilli()

	policyMessage := func(update entpolicy.Update, timestamp int64) entmoot.Message {
		raw, err := json.Marshal(update)
		if err != nil {
			t.Fatal(err)
		}
		signer, err := signing.NewLocalSigner(founderInfo, founder)
		if err != nil {
			t.Fatal(err)
		}
		message, err := signing.SignMessage(ctx, signer, entmoot.Message{
			Version: 2, GroupID: gid, Author: founderInfo, Timestamp: timestamp,
			RosterHead: &head, Topics: []string{entpolicy.UpdateTopic}, Content: raw,
		})
		if err != nil {
			t.Fatal(err)
		}
		return message
	}
	loser := policyMessage(entpolicy.NewUpdate(gid, nil, now, 7), now)
	winner := loser
	for i := int64(1); bytes.Compare(winner.ID[:], loser.ID[:]) <= 0; i++ {
		winner = policyMessage(entpolicy.NewUpdate(gid, &p, now, 7), now+i*winnerStepMS)
	}

	for name, order := range map[string][]entmoot.Message{
		"winner last":  {loser, winner},
		"winner first": {winner, loser},
	} {
		t.Run(name, func(t *testing.T) {
			policies, err := entpolicy.OpenFileStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			messages, err := store.OpenSQLite(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer messages.Close()
			received := mustOpenGroup(t, root, gid)
			defer mustCloseGroup(t, received)
			wrapped := &policyMessageStore{MessageStore: messages, group: received, policies: policies}
			for _, message := range order {
				if _, err := wrapped.Put(ctx, gid, message); err != nil {
					t.Fatal(err)
				}
			}
			if got, ok, err := policies.Get(ctx, gid); err != nil || !ok || got != p {
				t.Fatalf("policy = %+v ok=%t err=%v, want the one with the higher message id", got, ok, err)
			}
		})
	}

	// An older version kept the update that came first and no message id.
	messages, err := store.OpenSQLite(root)
	if err != nil {
		t.Fatal(err)
	}
	for _, message := range []entmoot.Message{loser, winner} {
		if _, err := messages.Put(ctx, gid, message); err != nil {
			t.Fatal(err)
		}
	}
	if err := messages.Close(); err != nil {
		t.Fatal(err)
	}
	policies, err := entpolicy.OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := policies.ApplyUpdate(ctx, entpolicy.NewUpdate(gid, nil, now, 7), entmoot.MessageID{}); err != nil {
		t.Fatal(err)
	}
	node := startPolicyRuntimeNode(t, ctx, root, founder, gid)
	assertRuntimePolicy(t, ctx, node, 7, &p)
}

// The replay at start also counts policy updates from before the group was
// converted: catch-up accepts them with the proof from the conversion.
func TestGroupRuntimeReplaysConvertedPolicies(t *testing.T) {
	ctx := withTestContext(t)
	root := t.TempDir()
	gid := daemonTestGroupID(0xbc)
	founder, _ := mustDaemonIdentity(t)
	p := restrictiveRuntimePolicy()
	policyMessage := func(set *entpolicy.Policy, timestamp int64) entmoot.Message {
		raw, err := json.Marshal(entpolicy.NewUpdate(gid, set, 1_700_000_000_100, 7))
		if err != nil {
			t.Fatal(err)
		}
		return signLegacyMessage(t, founder, entmoot.Message{
			GroupID: gid, Timestamp: timestamp, Topics: []string{entpolicy.UpdateTopic}, Content: raw,
		})
	}
	loser := policyMessage(nil, 1_700_000_000_100)
	winner := loser
	for at := loser.Timestamp + 1; bytes.Compare(winner.ID[:], loser.ID[:]) <= 0; at++ {
		winner = policyMessage(&p, at)
	}
	mustConvertLegacyGroup(t, root, gid, founder, loser, winner)
	mustAdoptCheckpointZero(t, root, gid, founder)

	policies, err := entpolicy.OpenFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := policies.ApplyUpdate(ctx, entpolicy.NewUpdate(gid, nil, loser.Timestamp, 7), loser.ID); err != nil {
		t.Fatal(err)
	}
	node := startPolicyRuntimeNode(t, ctx, root, founder, gid)
	assertRuntimePolicy(t, ctx, node, 7, &p)
}

// A new member's first message can reach a node before its join does. The join
// must release it at once, not at the next membership round.
func TestJoinReleasesTheFirstMessageThatOvertookIt(t *testing.T) {
	ctx := withTestContext(t)
	gid := daemonTestGroupID(0xba)
	founderIdentity, _ := mustDaemonIdentity(t)
	newcomerIdentity, _ := mustDaemonIdentity(t)
	founderRoot, newcomerRoot := t.TempDir(), t.TempDir()
	policy := membership.DefaultPolicy()
	policy.JoinRule = membership.JoinRuleOpen
	mustCreateGroup(t, founderRoot, gid, founderIdentity, policy)
	group := mustOpenGroup(t, founderRoot, gid)
	checkpoint := group.Canonical()
	mustCloseGroup(t, group)
	adopted, err := membership.Adopt(newcomerRoot, checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	join, err := adopted.SignRecord(newcomerIdentity, membership.Record{Kind: membership.KindJoin})
	if err != nil {
		t.Fatal(err)
	}
	mustCloseGroup(t, adopted)
	founder := startPolicyRuntimeNode(t, ctx, founderRoot, founderIdentity, gid)
	newcomer := startPolicyRuntimeNode(t, ctx, newcomerRoot, newcomerIdentity, gid)
	connectBothWays(t, ctx, founder.host, newcomer.host)
	var message entmoot.Message
	for attempt := 0; founder.session.live.QuarantinedMessages() == 0; attempt++ {
		message = newcomer.message(t, ctx, []string{"chat"}, []byte(fmt.Sprintf("hello-%d", attempt)))
		if _, err := newcomer.session.live.Publish(ctx, message); err != nil {
			t.Fatal(err)
		}
		select {
		case <-ctx.Done():
			t.Fatal("the founder's node never held a message of the member it does not know")
		case <-time.After(100 * time.Millisecond):
		}
	}
	if _, err := founder.session.group.Apply(join); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(2 * time.Second); ; {
		if has, err := founder.runtime.store.Has(ctx, gid, message.ID); err != nil {
			t.Fatal(err)
		} else if has {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the join did not release the message held for it")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A node whose clock runs behind joined at a time still ahead of it. What it
// publishes now must be acceptable to a node that learns of it from history,
// unless nodes would refuse a message dated that far ahead altogether.
func TestPublishOnASlowClockIsNotDatedBeforeTheJoin(t *testing.T) {
	for name, c := range map[string]struct {
		ahead     time.Duration
		afterJoin bool
	}{
		"within the message allowance": {time.Minute, true},
		"beyond it":                    {4 * time.Minute, false},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := withTestContext(t)
			gid := daemonTestGroupID(0xbb)
			founder, _ := mustDaemonIdentity(t)
			newcomer, _ := mustDaemonIdentity(t)
			founderRoot, root := t.TempDir(), t.TempDir()
			policy := membership.DefaultPolicy()
			policy.JoinRule = membership.JoinRuleOpen
			mustCreateGroup(t, founderRoot, gid, founder, policy)
			group := mustOpenGroup(t, founderRoot, gid)
			checkpoint := group.Canonical()
			mustCloseGroup(t, group)
			adopted, err := membership.Adopt(root, checkpoint)
			if err != nil {
				t.Fatal(err)
			}
			adopted.SetNow(func() time.Time { return time.Now().Add(c.ahead) })
			join, err := adopted.SignRecord(newcomer, membership.Record{Kind: membership.KindJoin})
			if err != nil {
				t.Fatal(err)
			}
			mustCloseGroup(t, adopted)
			node := startPolicyRuntimeNode(t, ctx, root, newcomer, gid)
			server := node.server()
			var logged bytes.Buffer
			previousLogger := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&logged, nil)))
			resp, frame := server.publishLocalMessage(ctx, gid, []string{"chat"}, []byte("hello"))
			slog.SetDefault(previousLogger)
			if frame != nil {
				t.Fatalf("publish: %s", frame.Message)
			}
			if afterJoin := resp.TimestampMS >= join.Timestamp; afterJoin != c.afterJoin {
				t.Errorf("dated after the join: %t, want %t", afterJoin, c.afterJoin)
			}
			message, err := node.runtime.store.Get(ctx, gid, resp.MessageID)
			if err != nil {
				t.Fatal(err)
			}
			if err := libp2ptransport.VerifyHistoricalMessage(node.session.group, message, time.Now()); (err == nil) != c.afterJoin {
				t.Errorf("a node catching up says %v, want accepted: %t", err, c.afterJoin)
			}
			if warned := strings.Contains(logged.String(), "clock is too far behind its join"); warned == c.afterJoin {
				t.Errorf("warned about the clock: %t, want %t", warned, !c.afterJoin)
			}
			// The same words again are another message, dated later.
			last := resp
			for i := range 4 {
				next, frame := server.publishLocalMessage(ctx, gid, []string{"chat"}, []byte("hello"))
				if frame != nil {
					t.Fatalf("publish again: %s", frame.Message)
				}
				if next.MessageID == last.MessageID || next.TimestampMS <= last.TimestampMS {
					t.Fatalf("message %d is dated %d ms after the one before it, same id: %t", i, next.TimestampMS-last.TimestampMS, next.MessageID == last.MessageID)
				}
				last = next
			}
			if !c.afterJoin {
				return
			}
			// Leaving does not disown what the member wrote.
			newest, err := node.runtime.store.Get(ctx, gid, last.MessageID)
			if err != nil {
				t.Fatal(err)
			}
			node.runtime.Close()
			if code, _, stderr := runRosterCommand(t, daemonFlags(t, root, newcomer), "leave", "-group", gid.String()); code != exitOK {
				t.Fatalf("roster leave code = %d (%s)", code, stderr)
			}
			left := mustOpenGroup(t, root, gid)
			defer mustCloseGroup(t, left)
			if left.IsMemberID(node.runtime.binding.MemberID) {
				t.Fatal("still a member after leaving")
			}
			if err := libp2ptransport.VerifyHistoricalMessage(left, newest, time.Now()); err != nil {
				t.Errorf("a node catching up after the leave refuses the last message: %v", err)
			}
		})
	}
}

// Publishes that run at the same time are separate messages, also when they
// say the same.
func TestConcurrentPublishesOfTheSameTextAreSeparateMessages(t *testing.T) {
	ctx := withTestContext(t)
	node, _ := policyRuntimePair(t, ctx, daemonTestGroupID(0xbc))
	server := node.server()
	const publishes = 16
	responses := make(chan *ipc.PublishResp, publishes)
	for range publishes {
		go func() {
			resp, frame := server.publishLocalMessage(ctx, node.session.groupID, []string{"chat"}, []byte("hello"))
			if frame != nil {
				t.Errorf("publish: %s", frame.Message)
			}
			responses <- resp
		}()
	}
	dates := map[int64]bool{}
	ids := map[entmoot.MessageID]bool{}
	for range publishes {
		if resp := <-responses; resp != nil {
			dates[resp.TimestampMS] = true
			ids[resp.MessageID] = true
		}
	}
	if len(dates) != publishes || len(ids) != publishes {
		t.Fatalf("%d publishes gave %d dates and %d messages", publishes, len(dates), len(ids))
	}
}

// Messages that fill the time a new one may be dated ahead do not make it
// share the date of one of them.
func TestMessageTimeUsesNoDateTwice(t *testing.T) {
	ctx := withTestContext(t)
	node, _ := policyRuntimePair(t, ctx, daemonTestGroupID(0xbe))
	self := node.runtime.binding.MemberID
	author, _ := node.session.group.MemberInfoByID(self)
	now := time.Now().UnixMilli()
	limit := maxOrderLead.Milliseconds()
	var held []entmoot.Message
	for _, ahead := range []int64{limit, 0, limit - 1} {
		held = append(held, entmoot.Message{Author: author, Timestamp: now + ahead})
	}
	for i := range int64(3) {
		date := node.session.messageTime(self, node.session.group.Canonical().ID, now, held)
		if want := now + limit + 1 + i; date != want {
			t.Fatalf("message %d is dated %d ms ahead, want %d", i, date-now, want-now)
		}
		held = append(held, entmoot.Message{Author: author, Timestamp: date})
	}
}

// A clock that ran fast left a message dated ahead. Once it is corrected, new
// messages are dated by it again: following the old one would date them where
// a node with a slightly slower clock refuses them.
func TestPublishAfterAFastClockIsCorrectedIsDatedNow(t *testing.T) {
	ctx := withTestContext(t)
	node, _ := policyRuntimePair(t, ctx, daemonTestGroupID(0xbd))
	gid := node.session.groupID
	author, _ := node.session.group.MemberInfoByID(node.runtime.binding.MemberID)
	signer, err := signing.NewLocalSigner(author, node.identity)
	if err != nil {
		t.Fatal(err)
	}
	head := node.session.group.Canonical().ID
	early, err := signing.SignMessage(ctx, signer, entmoot.Message{
		Version: 2, GroupID: gid, Author: author, Timestamp: time.Now().Add(time.Minute).UnixMilli(),
		RosterHead: &head, Topics: []string{"chat"}, Content: []byte("early"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := node.runtime.store.Put(ctx, gid, early); err != nil {
		t.Fatal(err)
	}
	var last int64
	for i := range 3 {
		resp, frame := node.server().publishLocalMessage(ctx, gid, []string{"chat"}, []byte("hello"))
		if frame != nil {
			t.Fatalf("publish: %s", frame.Message)
		}
		if resp.TimestampMS >= early.Timestamp {
			t.Fatalf("message %d follows the one dated a minute ahead", i)
		}
		if resp.TimestampMS <= last {
			t.Fatalf("message %d is not dated after the one before it", i)
		}
		last = resp.TimestampMS
	}
}

type policyRuntimeNode struct {
	runtime  *groupRuntime
	session  *groupSession
	host     host.Host
	identity *keystore.Identity
}

// server is the part of the node's control socket that publishes.
func (n *policyRuntimeNode) server() *ipcServer {
	return &ipcServer{
		memberID: n.runtime.binding.MemberID, peerID: n.host.ID().String(),
		identity: n.identity, runtime: n.runtime, store: n.runtime.store,
	}
}

func startPolicyRuntimeNode(t *testing.T, ctx context.Context, root string, identity *keystore.Identity, gid entmoot.GroupID) *policyRuntimeNode {
	t.Helper()
	runtime, session, h := startTestRuntime(t, ctx, root, identity, gid)
	t.Cleanup(func() { runtime.Close(); _ = h.Close() })
	return &policyRuntimeNode{runtime: runtime, session: session, host: h, identity: identity}
}

func policyRuntimePair(t *testing.T, ctx context.Context, gid entmoot.GroupID) (*policyRuntimeNode, *policyRuntimeNode) {
	t.Helper()
	founder, _ := mustDaemonIdentity(t)
	founderRoot := t.TempDir()
	mustCreateGroup(t, founderRoot, gid, founder, membership.DefaultPolicy())
	return startPolicyRuntimePair(t, ctx, founderRoot, founder, gid)
}

// startPolicyRuntimePair starts the founder of the group in founderRoot and a
// member that has only just joined it. They are not connected.
func startPolicyRuntimePair(t *testing.T, ctx context.Context, founderRoot string, founder *keystore.Identity, gid entmoot.GroupID) (*policyRuntimeNode, *policyRuntimeNode) {
	t.Helper()
	member, memberInfo := mustDaemonIdentity(t)
	memberRoot := t.TempDir()
	group := mustOpenGroup(t, founderRoot, gid)
	join := mustJoinWithInvite(t, group, member, mustDaemonInvite(t, group, founder, memberInfo, 1))
	checkpoint := group.Canonical()
	mustCloseGroup(t, group)
	adopted, err := membership.Adopt(memberRoot, checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := adopted.Apply(join); err != nil {
		t.Fatal(err)
	}
	mustCloseGroup(t, adopted)
	return startPolicyRuntimeNode(t, ctx, founderRoot, founder, gid), startPolicyRuntimeNode(t, ctx, memberRoot, member, gid)
}

func restrictiveRuntimePolicy() entpolicy.Policy {
	p := entpolicy.Standard()
	p.MaxMessageBytes = 8
	p.MessageRatePerAuthor = "1/hour"
	p.MessageBurstPerAuthor = 1
	return p
}

func (n *policyRuntimeNode) message(t *testing.T, ctx context.Context, topics []string, content []byte) entmoot.Message {
	t.Helper()
	author, ok := n.session.group.MemberInfoByID(n.runtime.binding.MemberID)
	if !ok {
		t.Fatal("fixture identity missing from group")
	}
	return signRuntimePolicyMessage(t, ctx, n.session.groupID, n.session.group.Canonical().ID, n.identity, author, topics, content)
}

func signRuntimePolicyMessage(t *testing.T, ctx context.Context, gid entmoot.GroupID, head entmoot.RosterEntryID, identity *keystore.Identity, author entmoot.NodeInfo, topics []string, content []byte) entmoot.Message {
	t.Helper()
	signer, err := signing.NewLocalSigner(author, identity)
	if err != nil {
		t.Fatal(err)
	}
	message, err := signing.SignMessage(ctx, signer, entmoot.Message{
		Version: 2, GroupID: gid, Author: author, Timestamp: time.Now().UnixMilli(),
		RosterHead: &head, Topics: topics, Content: content,
	})
	if err != nil {
		t.Fatal(err)
	}
	return message
}

func (n *policyRuntimeNode) policyMessage(t *testing.T, ctx context.Context, update entpolicy.Update) entmoot.Message {
	t.Helper()
	raw, err := json.Marshal(update)
	if err != nil {
		t.Fatal(err)
	}
	return n.message(t, ctx, []string{entpolicy.UpdateTopic}, raw)
}

func assertRuntimePolicy(t *testing.T, ctx context.Context, node *policyRuntimeNode, sequence uint64, expected *entpolicy.Policy) {
	t.Helper()
	actual, configured, err := node.runtime.policyStore.Get(ctx, node.session.groupID)
	if err != nil || configured != (expected != nil) || (expected != nil && actual != *expected) {
		t.Fatalf("runtime policy = %+v configured=%v err=%v; want %+v", actual, configured, err, expected)
	}
	got, known, err := node.runtime.policyStore.Sequence(ctx, node.session.groupID)
	if err != nil || got != sequence || known != (sequence != 0) {
		t.Fatalf("runtime policy sequence = %d known=%v err=%v; want %d", got, known, err, sequence)
	}
}

func assertRuntimeContentPolicy(t *testing.T, ctx context.Context, node *policyRuntimeNode, restricted bool, label string) {
	t.Helper()
	message := node.message(t, ctx, []string{"chat"}, []byte("larger than eight bytes: "+label))
	_, err := node.session.live.Publish(ctx, message)
	if restricted && err == nil {
		t.Fatal("ordinary oversized publish succeeded under restrictive policy")
	}
	if !restricted && err != nil {
		t.Fatalf("ordinary publish remained restricted after clear: %v", err)
	}
}

func waitPolicyMessage(t *testing.T, ctx context.Context, node *policyRuntimeNode, message entmoot.Message, catchup bool) {
	t.Helper()
	update, err := entpolicy.ParseUpdate(message.Content)
	if err != nil {
		t.Fatal(err)
	}
	for {
		if catchup {
			node.runtime.catchUp(ctx, node.session)
		}
		held, err := node.runtime.store.Has(ctx, node.session.groupID, message.ID)
		if err != nil {
			t.Fatal(err)
		}
		// The insert precedes policy application, so observing the message
		// alone is not enough to know the receiving worker has applied it.
		sequence, _, err := node.runtime.policyStore.Sequence(ctx, node.session.groupID)
		if err != nil {
			t.Fatal(err)
		}
		if held && sequence >= update.Sequence {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("policy message was not received and applied (catchup=%v): %v", catchup, ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func waitPolicyLiveLink(t *testing.T, ctx context.Context, from, to *policyRuntimeNode) {
	t.Helper()
	// Gossip subscriptions propagate asynchronously. Probe with fresh signed
	// messages instead of a fixed sleep or relying on private pubsub fields.
	for attempt := 0; ; attempt++ {
		message := from.message(t, ctx, []string{"chat"}, []byte(fmt.Sprintf("live-ready-%d", attempt)))
		if _, err := from.session.live.Publish(ctx, message); err != nil {
			t.Fatal(err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("live subscriptions never became ready: %v", ctx.Err())
		case <-time.After(25 * time.Millisecond):
		}
		messages, err := to.runtime.store.Range(ctx, to.session.groupID, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, received := range messages {
			if strings.HasPrefix(string(received.Content), "live-ready-") {
				return
			}
		}
	}
}
