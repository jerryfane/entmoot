package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	libp2p "github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/event"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	relayclient "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/client"
	"github.com/libp2p/go-libp2p/p2p/protocol/identify"
	multiaddr "github.com/multiformats/go-multiaddr"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/canonical"
	"entmoot/pkg/entmoot/conversion"
	"entmoot/pkg/entmoot/keystore"
	"entmoot/pkg/entmoot/membership"
	"entmoot/pkg/entmoot/store"
	libp2ptransport "entmoot/pkg/entmoot/transport/libp2p"
)

func TestGroupRuntimeServesConvertedLegacyHistory(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	root := t.TempDir()
	founder, err := keystore.Generate()
	if err != nil {
		t.Fatal(err)
	}
	member, err := keystore.Generate()
	if err != nil {
		t.Fatal(err)
	}
	// This ID exercises padding and the alphabet differences in directory names.
	groupID := entmoot.GroupID{0xfb, 0xff, 0xff}
	message := signLegacyMessage(t, founder, entmoot.Message{
		GroupID: groupID, Timestamp: 1_700_000_000_100,
		Topics: []string{"legacy/history"}, Content: []byte("converted private history"),
	})
	encoded, err := canonical.Encode(message)
	if err != nil {
		t.Fatal(err)
	}
	mustConvertLegacyGroup(t, root, groupID, founder, message)
	serverHost, serverBinding, err := libp2ptransport.NewHost(ctx, founder, libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	defer serverHost.Close()
	clientHost, clientBinding, err := libp2ptransport.NewHost(ctx, member, libp2p.NoListenAddrs)
	if err != nil {
		t.Fatal(err)
	}
	defer clientHost.Close()
	// The converted chain has no checkpoint, so the founder mints one before
	// the daemon can serve the group. The genesis entry of a Pilot-era chain
	// names its founder by node id alone, so the checkpoint restates that
	// founder under the member identity derived from the same key.
	mustAdoptCheckpointZero(t, root, groupID, founder)
	group, err := membership.Open(root, groupID)
	if err != nil {
		t.Fatal(err)
	}
	memberInfo := entmoot.NodeInfo{MemberID: &clientBinding.MemberID, PeerID: clientHost.ID().String(), EntmootPubKey: member.PublicKey}
	mustJoinWithInvite(t, group, member, mustDaemonInvite(t, group, founder, memberInfo, 1))
	if err := group.Close(); err != nil {
		t.Fatal(err)
	}
	messages, err := store.OpenSQLite(root)
	if err != nil {
		t.Fatal(err)
	}
	defer messages.Close()
	runtime, err := newGroupRuntime(groupRuntimeConfig{
		Identity: founder, DataDir: root, Store: messages, Notify: newNotifyingStore(messages, nil),
		Host: serverHost, Binding: serverBinding, Mode: libp2ptransport.DirectConnectivity,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	session, _, err := runtime.AddLocalGroup(ctx, groupID)
	if err != nil {
		t.Fatal(err)
	}
	response, err := libp2ptransport.RequestHistoryPage(ctx, clientHost, peer.AddrInfo{ID: serverHost.ID(), Addrs: serverHost.Addrs()}, libp2ptransport.HistorySyncRequest{
		Version: 2, RequestID: "converted-history", GroupID: groupID,
		Mode: "bodies", IDs: []entmoot.MessageID{message.ID},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(response.Messages) != 1 || len(response.LegacyProofs) != 1 || response.LegacyProofs[0].MessageID != message.ID {
		t.Fatalf("converted history response = %+v", response)
	}
	got, err := canonical.Encode(response.Messages[0])
	if err != nil {
		t.Fatal(err)
	}
	// Byte identity is the contract here, not an incidental layout: the
	// founder's Ed25519 signature and the conversion proof's leaf are both
	// taken over exactly these canonical bytes, and this node did not sign
	// them and cannot re-derive them. A server that re-encodes a legacy
	// message even equivalently hands a receiver something unverifiable, so
	// the comparison is against the bytes the founder signed, computed by this
	// test rather than pasted in.
	if !bytes.Equal(got, encoded) {
		t.Fatalf("served legacy bytes differ from the signed bytes: served %d bytes, stored %d", len(got), len(encoded))
	}
	if err := libp2ptransport.VerifyHistoricalMessageWithProof(session.group, response.Messages[0], time.Now(), &response.LegacyProofs[0].Proof); err != nil {
		t.Fatalf("served conversion proof failed validation: %v", err)
	}
	t.Log("authenticated daemon member received 1 unchanged legacy message and 1 verified conversion proof")
}

func TestGroupRuntimeRecoversHistoryFromConnectedMemberWithoutAddresses(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	root := t.TempDir()
	founder, _ := mustDaemonIdentity(t)
	member, memberInfo := mustDaemonIdentity(t)
	groupID := entmoot.GroupID{0x71}
	mustCreateGroup(t, root, groupID, founder, membership.DefaultPolicy())
	group := mustOpenGroup(t, root, groupID)
	mustJoinWithInvite(t, group, member, mustDaemonInvite(t, group, founder, memberInfo, 1))
	mustCloseGroup(t, group)

	receiver, binding, err := libp2ptransport.NewHost(ctx, founder, libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	defer receiver.Close()
	sender, _, err := libp2ptransport.NewHost(ctx, member, libp2p.NoListenAddrs)
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	messages, err := store.OpenSQLite(root)
	if err != nil {
		t.Fatal(err)
	}
	defer messages.Close()
	source, err := store.OpenSQLite(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	runtime, err := newGroupRuntime(groupRuntimeConfig{
		Identity: founder, DataDir: root, Store: messages, Notify: newNotifyingStore(messages, nil),
		Host: receiver, Binding: binding, Mode: libp2ptransport.DirectConnectivity,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	session, _, err := runtime.AddLocalGroup(ctx, groupID)
	if err != nil {
		t.Fatal(err)
	}
	// A publication made before connectivity exists survives in the sender's
	// store. Do not broadcast it here: only authenticated history can recover it.
	message := mustSignedMessage(t, ctx, groupID, memberInfo, member, session.group.Canonical().ID)
	if _, err := source.Put(ctx, groupID, message); err != nil {
		t.Fatal(err)
	}
	history := &libp2ptransport.SyncServer{
		Host: sender, Store: source,
		Group: func(id entmoot.GroupID) (*membership.Group, bool) {
			return session.group, id == groupID
		},
	}
	if err := history.Install(); err != nil {
		t.Fatal(err)
	}
	if err := sender.Connect(ctx, peer.AddrInfo{ID: receiver.ID(), Addrs: receiver.Addrs()}); err != nil {
		t.Fatal(err)
	}
	if addresses := receiver.Peerstore().Addrs(sender.ID()); len(addresses) != 0 {
		t.Fatalf("outbound-only fixture unexpectedly advertises addresses: %v", addresses)
	}
	// Exercise the maintenance path directly, without waiting for its minute
	// ticker. The initial background pass may still own the catch-up lock.
	for {
		runtime.catchUp(ctx, session)
		found, err := messages.Has(ctx, groupID, message.ID)
		if err != nil {
			t.Fatal(err)
		}
		if found {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("connected member's stored message was not recovered")
		case <-time.After(10 * time.Millisecond):
		}
	}
	recovered, err := messages.Range(ctx, groupID, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(recovered) != 1 || recovered[0].ID != message.ID || !bytes.Equal(recovered[0].Signature, message.Signature) {
		t.Fatalf("recovered history differs from the original signed message: %+v", recovered)
	}
	if err := libp2ptransport.VerifyHistoricalMessageWithProof(session.group, recovered[0], time.Now(), nil); err != nil {
		t.Fatalf("recovered member message failed verification: %v", err)
	}
}

func TestGroupRuntimeCatchUpSkipsConnectedMemberWithoutHistory(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	root := t.TempDir()
	founder, _ := mustDaemonIdentity(t)
	member, memberInfo := mustDaemonIdentity(t)
	groupID := entmoot.GroupID{0x72}
	mustCreateGroup(t, root, groupID, founder, membership.DefaultPolicy())
	group := mustOpenGroup(t, root, groupID)
	mustJoinWithInvite(t, group, member, mustDaemonInvite(t, group, founder, memberInfo, 1))
	mustCloseGroup(t, group)

	node, binding, err := libp2ptransport.NewHost(ctx, founder, libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	// A browser member: connected and identified, serving neither history nor
	// peer records. The match function counts what the node proposes and
	// refuses everything, so each proposal earns a multistream "na".
	browser, _, err := libp2ptransport.NewHost(ctx, member, libp2p.NoListenAddrs)
	if err != nil {
		t.Fatal(err)
	}
	defer browser.Close()
	var proposals atomic.Int32
	browser.SetStreamHandlerMatch("/test/browser-only/1", func(proposed protocol.ID) bool {
		if proposed == libp2ptransport.HistoryProtocol || proposed == libp2ptransport.PeerRecordProtocol {
			proposals.Add(1)
		}
		return false
	}, func(network.Stream) {})
	if err := browser.Connect(ctx, peer.AddrInfo{ID: node.ID(), Addrs: node.Addrs()}); err != nil {
		t.Fatal(err)
	}
	waitSkipped(t, &groupRuntime{host: node}, browser.ID(), libp2ptransport.HistoryProtocol)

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
	session, _, err := runtime.AddLocalGroup(ctx, groupID)
	if err != nil {
		t.Fatal(err)
	}
	// Either this call runs a full pass, or the initial background pass holds
	// the lock; taking the lock afterwards waits for that one to finish.
	runtime.catchUp(ctx, session)
	session.catchup.Lock()
	session.catchup.Unlock()
	if got := proposals.Load(); got != 0 {
		t.Fatalf("catch-up proposed history or peer records %d times to a member that serves neither", got)
	}
}

func TestServingProtocolKeepsReconnectedPeerUntilIdentifyFinishes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	nodeIdentity, _ := mustDaemonIdentity(t)
	memberIdentity, _ := mustDaemonIdentity(t)
	node, _, err := libp2ptransport.NewHost(ctx, nodeIdentity, libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	member, _, err := libp2ptransport.NewHost(ctx, memberIdentity, libp2p.NoListenAddrs)
	if err != nil {
		t.Fatal(err)
	}
	defer member.Close()
	runtime := &groupRuntime{host: node}
	nodeInfo := peer.AddrInfo{ID: node.ID(), Addrs: node.Addrs()}
	candidates := []peer.AddrInfo{{ID: member.ID()}}

	if err := member.Connect(ctx, nodeInfo); err != nil {
		t.Fatal(err)
	}
	waitSkipped(t, runtime, member.ID(), libp2ptransport.HistoryProtocol)
	if got := runtime.servingProtocol(candidates, libp2ptransport.HistoryProtocol); len(got) != 0 {
		t.Fatalf("identified member without history kept: %v", got)
	}

	// Reconnect with the member's identify answer held back: the node's
	// peerstore still has the list from the first connection, which the
	// member may have outgrown.
	if err := node.Network().ClosePeer(member.ID()); err != nil {
		t.Fatal(err)
	}
	if err := member.Network().ClosePeer(node.ID()); err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	defer close(release)
	member.SetStreamHandler(identify.ID, func(s network.Stream) {
		<-release
		_ = s.Reset()
	})
	if err := member.Connect(ctx, nodeInfo); err != nil {
		t.Fatal(err)
	}
	waitConnected(ctx, t, node, member.ID())
	known, err := node.Peerstore().GetProtocols(member.ID())
	if err != nil || len(known) == 0 || slices.Contains(known, libp2ptransport.HistoryProtocol) {
		t.Fatalf("want the first connection's protocol list, got %v (%v)", known, err)
	}
	if got := runtime.servingProtocol(candidates, libp2ptransport.HistoryProtocol); len(got) != 1 {
		t.Fatal("member skipped on its previous connection's protocol list before identify finished")
	}
}

func TestServingProtocolKeepsPeerWhoseIdentifyFailed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	nodeIdentity, _ := mustDaemonIdentity(t)
	memberIdentity, _ := mustDaemonIdentity(t)
	node, _, err := libp2ptransport.NewHost(ctx, nodeIdentity, libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	member, _, err := libp2ptransport.NewHost(ctx, memberIdentity, libp2p.NoListenAddrs)
	if err != nil {
		t.Fatal(err)
	}
	defer member.Close()
	runtime := &groupRuntime{host: node}
	nodeInfo := peer.AddrInfo{ID: node.ID(), Addrs: node.Addrs()}
	candidates := []peer.AddrInfo{{ID: member.ID()}}

	if err := member.Connect(ctx, nodeInfo); err != nil {
		t.Fatal(err)
	}
	waitSkipped(t, runtime, member.ID(), libp2ptransport.HistoryProtocol)

	// The member starts serving history and reconnects, and identify on the
	// new connection fails. Push is off on the node, so the only list it has
	// is the first connection's.
	node.RemoveStreamHandler(identify.IDPush)
	if err := node.Network().ClosePeer(member.ID()); err != nil {
		t.Fatal(err)
	}
	if err := member.Network().ClosePeer(node.ID()); err != nil {
		t.Fatal(err)
	}
	member.SetStreamHandler(libp2ptransport.HistoryProtocol, func(s network.Stream) { _ = s.Close() })
	member.SetStreamHandler(identify.ID, func(s network.Stream) { _ = s.Reset() })
	failures, err := node.EventBus().Subscribe(new(event.EvtPeerIdentificationFailed))
	if err != nil {
		t.Fatal(err)
	}
	defer failures.Close()
	if err := member.Connect(ctx, nodeInfo); err != nil {
		t.Fatal(err)
	}
	for failed := false; !failed; {
		select {
		case e := <-failures.Out():
			failed = e.(event.EvtPeerIdentificationFailed).Peer == member.ID()
		case <-ctx.Done():
			t.Fatal("identify on the new connection did not fail")
		}
	}
	known, err := node.Peerstore().GetProtocols(member.ID())
	if err != nil || len(known) == 0 || slices.Contains(known, libp2ptransport.HistoryProtocol) {
		t.Fatalf("want the first connection's protocol list, got %v (%v)", known, err)
	}
	if got := runtime.servingProtocol(candidates, libp2ptransport.HistoryProtocol); len(got) != 1 {
		t.Fatal("member skipped on its previous connection's protocol list after identify failed")
	}
	stream, err := node.NewStream(ctx, member.ID(), libp2ptransport.HistoryProtocol)
	if err != nil {
		t.Fatalf("member does serve history: %v", err)
	}
	_ = stream.Close()
}

func TestServingProtocolChecksRelayedConnections(t *testing.T) {
	for _, profile := range []struct {
		name    string
		newNode func(context.Context, *keystore.Identity, peer.AddrInfo) (host.Host, error)
	}{
		{"basic host", func(ctx context.Context, identity *keystore.Identity, _ peer.AddrInfo) (host.Host, error) {
			node, _, err := libp2ptransport.NewHost(ctx, identity, libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
			return node, err
		}},
		// The daemon's relay-only profile wraps the libp2p host.
		{"relay-only configured host", func(ctx context.Context, identity *keystore.Identity, relay peer.AddrInfo) (host.Host, error) {
			node, _, err := libp2ptransport.NewConfiguredHost(ctx, identity, libp2ptransport.HostConfig{
				Mode: libp2ptransport.RelayOnlyConnectivity, ControlledRelays: []peer.AddrInfo{relay},
			})
			return node, err
		}},
	} {
		t.Run(profile.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			relayIdentity, _ := mustDaemonIdentity(t)
			memberIdentity, _ := mustDaemonIdentity(t)
			nodeIdentity, _ := mustDaemonIdentity(t)
			relayHost, _, err := libp2ptransport.NewHost(ctx, relayIdentity, libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"),
				libp2p.ForceReachabilityPublic(), libp2p.EnableRelayService())
			if err != nil {
				t.Fatal(err)
			}
			defer relayHost.Close()
			relay := peer.AddrInfo{ID: relayHost.ID(), Addrs: relayHost.Addrs()}
			member, _, err := libp2ptransport.NewHost(ctx, memberIdentity, libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
			if err != nil {
				t.Fatal(err)
			}
			defer member.Close()
			// The relay service starts in the background, after its host.
			for {
				_, err := relayclient.Reserve(ctx, member, relay)
				if err == nil {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal(err)
				case <-time.After(10 * time.Millisecond):
				}
			}
			node, err := profile.newNode(ctx, nodeIdentity, relay)
			if err != nil {
				t.Fatal(err)
			}
			defer node.Close()
			circuit := relay.Addrs[0].Encapsulate(multiaddr.StringCast("/p2p/" + relay.ID.String() + "/p2p-circuit"))
			if err := node.Connect(ctx, peer.AddrInfo{ID: member.ID(), Addrs: []multiaddr.Multiaddr{circuit}}); err != nil {
				t.Fatal(err)
			}
			if state := node.Network().Connectedness(member.ID()); state != network.Limited {
				t.Fatalf("want only a relay circuit to the member, got %s", state)
			}
			runtime := &groupRuntime{host: node}
			waitSkipped(t, runtime, member.ID(), libp2ptransport.HistoryProtocol)

			// The member starts serving history among more protocols than
			// the peerstore holds (128), and reconnects. The peerstore refuses
			// the new list and keeps the first connection's, but the new
			// connection's identify advertised history.
			if err := node.Network().ClosePeer(member.ID()); err != nil {
				t.Fatal(err)
			}
			if err := member.Network().ClosePeer(node.ID()); err != nil {
				t.Fatal(err)
			}
			for i := range 130 {
				member.SetStreamHandler(protocol.ID(fmt.Sprintf("/entmoot/test/%d", i)), func(s network.Stream) { _ = s.Reset() })
			}
			member.SetStreamHandler(libp2ptransport.HistoryProtocol, func(s network.Stream) { _ = s.Close() })
			if err := node.Connect(ctx, peer.AddrInfo{ID: member.ID(), Addrs: []multiaddr.Multiaddr{circuit}}); err != nil {
				t.Fatal(err)
			}
			// Skipped for a protocol it lacks: identify finished on every
			// current connection.
			waitSkipped(t, runtime, member.ID(), "/entmoot/test/unserved")
			known, err := node.Peerstore().GetProtocols(member.ID())
			if err != nil || len(known) == 0 || slices.Contains(known, libp2ptransport.HistoryProtocol) {
				t.Fatalf("want the first connection's protocol list, got %v (%v)", known, err)
			}
			// libp2p refreshes what a host advertises in the background, so the
			// first answer can still be the one from before history was served;
			// a push then corrects it.
			for deadline := time.Now().Add(10 * time.Second); len(runtime.servingProtocol([]peer.AddrInfo{{ID: member.ID()}}, libp2ptransport.HistoryProtocol)) != 1; time.Sleep(10 * time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatal("member skipped on the peerstore's protocol list although its identify advertised history")
				}
			}
		})
	}
}

// waitSkipped waits until servingProtocol drops id for proto: identify runs
// in the background once a connection opens.
func waitSkipped(t *testing.T, r *groupRuntime, id peer.ID, proto protocol.ID) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for len(r.servingProtocol([]peer.AddrInfo{{ID: id}}, proto)) != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("peer identified without %s kept", proto)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// waitConnected waits until h holds a connection to id.
func waitConnected(ctx context.Context, t *testing.T, h host.Host, id peer.ID) []network.Conn {
	t.Helper()
	for {
		if conns := h.Network().ConnsToPeer(id); len(conns) > 0 {
			return conns
		}
		select {
		case <-ctx.Done():
			t.Fatal("no connection")
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// signLegacyMessage signs a version-0 message of the founder of the group
// mustConvertLegacyGroup makes.
func signLegacyMessage(t *testing.T, founder *keystore.Identity, message entmoot.Message) entmoot.Message {
	t.Helper()
	message.Author = entmoot.NodeInfo{PilotNodeID: 45981, EntmootPubKey: founder.PublicKey}
	message.ID = canonical.MessageID(message)
	payload, err := canonical.MessageSigningBytes(message)
	if err != nil {
		t.Fatal(err)
	}
	message.Signature = founder.Sign(payload)
	return message
}

// mustConvertLegacyGroup stores a Pilot-era group of just its founder, with
// these messages, and converts it. It has no checkpoint yet.
func mustConvertLegacyGroup(t *testing.T, root string, groupID entmoot.GroupID, founder *keystore.Identity, messages ...entmoot.Message) {
	t.Helper()
	groupDir := filepath.Join(root, "groups", base64.RawURLEncoding.EncodeToString(groupID[:]))
	if err := os.MkdirAll(groupDir, 0o700); err != nil {
		t.Fatal(err)
	}
	entry := entmoot.RosterEntry{
		Op: "add", Subject: entmoot.NodeInfo{PilotNodeID: 45981, EntmootPubKey: founder.PublicKey},
		Actor: 45981, Timestamp: 1_700_000_000_000,
	}
	entry.ID = canonical.RosterEntryID(entry)
	payload, err := canonical.RosterEntrySigningBytes(entry)
	if err != nil {
		t.Fatal(err)
	}
	entry.Signature = founder.Sign(payload)
	encoded, err := canonical.Encode(entry)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(groupDir, "roster.jsonl"), append(encoded, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	seedRuntimeLegacyMessages(t, filepath.Join(groupDir, "messages.sqlite"), messages)
	if err := conversion.Run(root, founder); err != nil {
		t.Fatal(err)
	}
}

func seedRuntimeLegacyMessages(t *testing.T, path string, messages []entmoot.Message) {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE messages(message_id BLOB PRIMARY KEY,group_id BLOB NOT NULL,author_node_id INTEGER NOT NULL,timestamp_ms INTEGER NOT NULL,content BLOB NOT NULL,parents BLOB NOT NULL,signature BLOB NOT NULL,canonical_bytes BLOB NOT NULL); CREATE INDEX idx_messages_group_author ON messages(group_id,author_node_id,timestamp_ms DESC); CREATE TABLE message_topics(message_id BLOB NOT NULL,topic TEXT NOT NULL,PRIMARY KEY(message_id,topic));`); err != nil {
		t.Fatal(err)
	}
	for _, message := range messages {
		encoded, err := canonical.Encode(message)
		if err != nil {
			t.Fatal(err)
		}
		parents, err := json.Marshal(message.Parents)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`INSERT INTO messages VALUES(?,?,?,?,?,?,?,?)`, message.ID[:], message.GroupID[:], int64(message.Author.PilotNodeID), message.Timestamp, message.Content, parents, message.Signature, encoded); err != nil {
			t.Fatal(err)
		}
		for _, topic := range message.Topics {
			if _, err := db.Exec(`INSERT INTO message_topics VALUES(?,?)`, message.ID[:], topic); err != nil {
				t.Fatal(err)
			}
		}
	}
}
