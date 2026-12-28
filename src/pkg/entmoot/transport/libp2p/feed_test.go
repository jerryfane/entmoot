package libp2ptransport

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	libp2p "github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/keystore"
	"entmoot/pkg/entmoot/membership"
	"entmoot/pkg/entmoot/signing"
	"entmoot/pkg/entmoot/store"
	"entmoot/pkg/entmoot/store/storetest"
	"entmoot/pkg/entmoot/topic"
)

func signedTopicMessage(t *testing.T, identity *keystore.Identity, group *membership.Group, groupID entmoot.GroupID, timestamp int64, content string, topics ...string) entmoot.Message {
	t.Helper()
	signer, err := signing.NewLocalSigner(mustNodeInfo(t, identity.PublicKey), identity)
	if err != nil {
		t.Fatal(err)
	}
	head := group.Canonical().ID
	message, err := signer.SignMessage(context.Background(), entmoot.Message{Version: 2, GroupID: groupID, Timestamp: timestamp, Topics: topics, Content: []byte(content), RosterHead: &head})
	if err != nil {
		t.Fatal(err)
	}
	return message
}

func mustHost(t *testing.T, ctx context.Context, identity *keystore.Identity) host.Host {
	t.Helper()
	h, _, err := NewHost(ctx, identity, libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })
	return h
}

func connect(t *testing.T, ctx context.Context, from, to host.Host) {
	t.Helper()
	if err := from.Connect(ctx, peer.AddrInfo{ID: to.ID(), Addrs: to.Addrs()}); err != nil {
		t.Fatal(err)
	}
}

// feedClient is the client end of a feed stream.
type feedClient struct {
	t      *testing.T
	stream network.Stream
	reader *bufio.Reader
}

func openFeed(t *testing.T, ctx context.Context, client host.Host, node peer.ID, request any) *feedClient {
	t.Helper()
	stream, err := client.NewStream(ctx, node, FeedProtocol)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stream.Reset() })
	feed := &feedClient{t: t, stream: stream, reader: bufio.NewReader(stream)}
	feed.send(request)
	return feed
}

func (f *feedClient) send(request any) {
	f.t.Helper()
	encoded, err := json.Marshal(request)
	if err != nil {
		f.t.Fatal(err)
	}
	if _, err := f.stream.Write(append(encoded, '\n')); err != nil {
		f.t.Fatal(err)
	}
}

func (f *feedClient) next() FeedFrame {
	f.t.Helper()
	_ = f.stream.SetReadDeadline(time.Now().Add(5 * time.Second))
	line, err := f.reader.ReadBytes('\n')
	if err != nil {
		f.t.Fatalf("read feed frame: %v (partial %q)", err, line)
	}
	var frame FeedFrame
	if err := json.Unmarshal(line, &frame); err != nil {
		f.t.Fatalf("feed frame %q: %v", line, err)
	}
	return frame
}

// nextMessage reads the next frame, which must carry a message, and returns
// the message's content.
func (f *feedClient) nextMessage() string {
	f.t.Helper()
	frame := f.next()
	if len(frame.Message) == 0 {
		f.t.Fatalf("frame %+v carries no message", frame)
	}
	var message entmoot.Message
	if err := json.Unmarshal(frame.Message, &message); err != nil {
		f.t.Fatal(err)
	}
	return string(message.Content)
}

// A member following some topics over a feed receives exactly the accepted
// live messages whose topics match, from any publisher, and a new request
// replaces its patterns.
func TestFeedDeliversMatchingLiveMessagesAndFollowsUpdates(t *testing.T) {
	setLateSubscriptionGrace(t, time.Hour) // the feed client is native and does not subscribe
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	nodeID, clientID, publisherID := mustIdentity(t), mustIdentity(t), mustIdentity(t)
	groupID, group := mustOpenGroup(t, nodeID, clientID, publisherID)
	node, client, publisher := mustHost(t, ctx, nodeID), mustHost(t, ctx, clientID), mustHost(t, ctx, publisherID)
	nodeStore := storetest.New(t)
	nodeLive, err := NewLiveGroup(ctx, LiveConfig{Host: node, GroupID: groupID, Group: group, Store: nodeStore})
	if err != nil {
		t.Fatal(err)
	}
	defer nodeLive.Close()
	publisherLive, err := NewLiveGroup(ctx, LiveConfig{Host: publisher, GroupID: groupID, Group: group, Store: storetest.New(t)})
	if err != nil {
		t.Fatal(err)
	}
	defer publisherLive.Close()
	connect(t, ctx, publisher, node)
	connect(t, ctx, client, node)
	feed := openFeed(t, ctx, client, node.ID(), FeedRequest{Version: 1, GroupID: groupID, Topics: []string{"world/hello/1,1", "plot/+"}})
	if frame := feed.next(); !frame.OK || frame.Version != 1 {
		t.Fatalf("open answered %+v", frame)
	}
	waitForMesh(t, publisherLive, 1)
	timestamp := time.Now().UnixMilli()
	publish := func(content string, topics ...string) {
		t.Helper()
		timestamp++
		message := signedTopicMessage(t, publisherID, group, groupID, timestamp, content, topics...)
		if _, err := publisherLive.Publish(ctx, message); err != nil {
			t.Fatal(err)
		}
		waitForStoredMessage(t, ctx, nodeStore, groupID, message.ID)
	}
	publish("other cell", "world/hello/2,2")
	publish("cell", "world/hello/1,1")
	publish("too deep", "plot/1/x")
	publish("plot", "plot/1")
	publish("no topics")
	publish("both", "world/hello/2,2", "plot/2")
	for _, want := range []string{"cell", "plot", "both"} {
		if got := feed.nextMessage(); got != want {
			t.Fatalf("feed delivered %q, want %q", got, want)
		}
	}
	feed.send(FeedRequest{Version: 1, GroupID: groupID, Topics: []string{"world/hello/2,2"}})
	if frame := feed.next(); !frame.OK {
		t.Fatalf("update answered %+v", frame)
	}
	publish("old cell", "world/hello/1,1")
	publish("new cell", "world/hello/2,2")
	if got := feed.nextMessage(); got != "new cell" {
		t.Fatalf("after update the feed delivered %q, want %q", got, "new cell")
	}
}

// A feed is open to current members only, and to well-formed requests.
func TestFeedRefusesNonMembersAndBadRequests(t *testing.T) {
	setLateSubscriptionGrace(t, time.Hour) // the feed client is native and does not subscribe
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	nodeID, memberID, outsiderID := mustIdentity(t), mustIdentity(t), mustIdentity(t)
	groupID, group := mustOpenGroup(t, nodeID, memberID)
	node, member, outsider := mustHost(t, ctx, nodeID), mustHost(t, ctx, memberID), mustHost(t, ctx, outsiderID)
	nodeLive, err := NewLiveGroup(ctx, LiveConfig{Host: node, GroupID: groupID, Group: group, Store: storetest.New(t)})
	if err != nil {
		t.Fatal(err)
	}
	defer nodeLive.Close()
	connect(t, ctx, member, node)
	connect(t, ctx, outsider, node)
	tooMany := make([]string, MaxFeedTopics+1)
	for i := range tooMany {
		tooMany[i] = fmt.Sprintf("t/%d", i)
	}
	cases := []struct {
		name    string
		client  host.Host
		request any
		want    SyncErrorCode
	}{
		{"outsider", outsider, FeedRequest{Version: 1, GroupID: groupID, Topics: []string{"a"}}, SyncUnauthorized},
		{"unknown group", member, FeedRequest{Version: 1, GroupID: entmoot.GroupID{1}, Topics: []string{"a"}}, SyncUnauthorized},
		{"bad pattern", member, FeedRequest{Version: 1, GroupID: groupID, Topics: []string{"a/#/b"}}, SyncMalformed},
		{"no patterns", member, FeedRequest{Version: 1, GroupID: groupID}, SyncMalformed},
		{"too many patterns", member, FeedRequest{Version: 1, GroupID: groupID, Topics: tooMany}, SyncMalformed},
		{"version", member, FeedRequest{Version: 2, GroupID: groupID, Topics: []string{"a"}}, SyncMalformed},
		{"unknown field", member, map[string]any{"version": 1, "group_id": groupID, "topics": []string{"a"}, "since": 1}, SyncMalformed},
	}
	for _, tc := range cases {
		if frame := openFeed(t, ctx, tc.client, node.ID(), tc.request).next(); frame.Error != tc.want {
			t.Errorf("%s: answered %+v, want error %q", tc.name, frame, tc.want)
		}
	}
	feed := openFeed(t, ctx, member, node.ID(), FeedRequest{Version: 1, GroupID: groupID, Topics: []string{"a"}})
	if frame := feed.next(); !frame.OK {
		t.Fatalf("member open answered %+v", frame)
	}
	feed.send(FeedRequest{Version: 1, GroupID: groupID, Topics: []string{"a/#/b"}})
	if frame := feed.next(); frame.Error != SyncMalformed {
		t.Fatalf("bad update answered %+v, want malformed", frame)
	}
}

// A node may finish starting, or begin to stop, while it looks a group up. Both
// the feed and the sync protocols must then not say "unauthorized".
func TestGroupLookupDuringStartOrStopIsNotARefusal(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for name, answers := range map[string][2]bool{"finished starting": {true, false}, "began to stop": {false, true}} {
		t.Run(name, func(t *testing.T) {
			node, client := mustHost(t, ctx, mustIdentity(t)), mustHost(t, ctx, mustIdentity(t))
			// Each request asks once before the lookup and at most once after.
			changing := func() func() bool {
				var asked atomic.Int32
				return func() bool { return answers[min(asked.Add(1), 2)-1] }
			}
			router, err := NewLiveRouter(ctx, node, changing())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = router.Close() })
			server := &SyncServer{Host: node, Store: storetest.New(t), Unready: changing(),
				Group: func(entmoot.GroupID) (*membership.Group, bool) { return nil, false }}
			if err := server.Install(); err != nil {
				t.Fatal(err)
			}
			connect(t, ctx, client, node)
			if frame := openFeed(t, ctx, client, node.ID(), FeedRequest{Version: 1, GroupID: entmoot.GroupID{1}, Topics: []string{"a"}}).next(); frame.Error != SyncInternal {
				t.Errorf("feed answered %+v, want %q", frame, SyncInternal)
			}
			response, _ := RequestMembership(ctx, client, peer.AddrInfo{ID: node.ID(), Addrs: node.Addrs()},
				MembershipSyncRequest{Version: 1, RequestID: "standing", GroupID: entmoot.GroupID{1}})
			if response.Error != SyncInternal {
				t.Errorf("membership answered %q, want %q", response.Error, SyncInternal)
			}
		})
	}
}

// A feed that falls behind keeps the newest feedQueueLength messages and
// reports how many it dropped, so a slow client cannot hold the node's
// memory or stall delivery to others.
func TestFeedQueueDropsOldestAndCountsThem(t *testing.T) {
	feed := &liveFeed{wake: make(chan struct{}, 1)}
	const sent = feedQueueLength + 44
	for i := range sent {
		feed.push([]byte(fmt.Sprintf("%d\n", i)))
	}
	drain := func() (lines []string) {
		for {
			line, _ := feed.next()
			if line == nil {
				return lines
			}
			lines = append(lines, string(line))
		}
	}
	lines := drain()
	if len(lines) != feedQueueLength+1 || lines[0] != `{"dropped":44}`+"\n" {
		t.Fatalf("drained %d lines starting %q, want the drop notice and %d messages", len(lines), lines[0], feedQueueLength)
	}
	if lines[1] != fmt.Sprintf("%d\n", sent-feedQueueLength) {
		t.Fatalf("oldest kept frame is %q", lines[1])
	}
	big := make([]byte, feedQueueBytes/2+1)
	feed.push(big)
	feed.push(big)
	if lines := drain(); len(lines) != 2 || lines[0] != `{"dropped":1}`+"\n" {
		t.Fatalf("over the byte cap drained %d lines, first %.20q", len(lines), lines[0])
	}
}

// A slow reader is popped one line at a time: messages that arrive while it
// reads still push out the oldest queued ones, and the client is told.
func TestFeedQueueKeepsDroppingWhileTheClientReads(t *testing.T) {
	feed := &liveFeed{wake: make(chan struct{}, 1)}
	for i := range feedQueueLength {
		feed.push([]byte(fmt.Sprintf("%d\n", i)))
	}
	if line, _ := feed.next(); string(line) != "0\n" {
		t.Fatalf("first line %q", line)
	}
	for i := range 10 {
		feed.push([]byte(fmt.Sprintf("late %d\n", i)))
	}
	if line, _ := feed.next(); string(line) != `{"dropped":9}`+"\n" {
		t.Fatalf("after falling behind the next line is %q, want the drop notice", line)
	}
}

// A client that follows a feed does not subscribe to the group topic but
// still publishes on it. The node must accept, rate-limit and relay its
// messages exactly as a subscriber's, and hand them to feeds.
func TestFeedOnlyClientPublishesThroughNode(t *testing.T) {
	setLateSubscriptionGrace(t, time.Hour) // the feed client is native and does not subscribe
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	nodeID, clientID, otherID := mustIdentity(t), mustIdentity(t), mustIdentity(t)
	groupID, group := mustOpenGroup(t, nodeID, clientID, otherID)
	node, client, other := mustHost(t, ctx, nodeID), mustHost(t, ctx, clientID), mustHost(t, ctx, otherID)
	var authorized atomic.Int32
	nodeLive, err := NewLiveGroup(ctx, LiveConfig{Host: node, GroupID: groupID, Group: group, Store: storetest.New(t), Authorize: func(entmoot.Message) error {
		authorized.Add(1)
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer nodeLive.Close()
	otherStore := storetest.New(t)
	otherLive, err := NewLiveGroup(ctx, LiveConfig{Host: other, GroupID: groupID, Group: group, Store: otherStore})
	if err != nil {
		t.Fatal(err)
	}
	defer otherLive.Close()
	connect(t, ctx, other, node)
	connect(t, ctx, client, node)
	gossip, err := pubsub.NewGossipSub(ctx, client, pubsub.WithMessageSignaturePolicy(pubsub.StrictSign), pubsub.WithMessageIdFn(envelopeMessageID))
	if err != nil {
		t.Fatal(err)
	}
	topic, err := gossip.Join(GroupTopic(groupID))
	if err != nil {
		t.Fatal(err)
	}
	defer topic.Close()
	for !containsPeer(topic.ListPeers(), node.ID()) {
		select {
		case <-ctx.Done():
			t.Fatal("client never learned the node's subscription")
		case <-time.After(20 * time.Millisecond):
		}
	}
	feed := openFeed(t, ctx, client, node.ID(), FeedRequest{Version: 1, GroupID: groupID, Topics: []string{"world/hello/+"}})
	if frame := feed.next(); !frame.OK {
		t.Fatalf("open answered %+v", frame)
	}
	waitForMesh(t, nodeLive, 1)
	message := signedTopicMessage(t, clientID, group, groupID, time.Now().UnixMilli(), "hello from a feed client", "world/hello/1,1")
	payload, err := json.Marshal(message)
	if err != nil {
		t.Fatal(err)
	}
	if err := topic.Publish(ctx, payload); err != nil {
		t.Fatal(err)
	}
	waitForStoredMessage(t, ctx, otherStore, groupID, message.ID)
	if got := feed.nextMessage(); got != "hello from a feed client" {
		t.Fatalf("feed delivered %q", got)
	}
	if got := authorized.Load(); got != 1 {
		t.Fatalf("node authorized the feed client's message %d times, want 1", got)
	}
}

func containsPeer(peers []peer.ID, want peer.ID) bool {
	for _, id := range peers {
		if id == want {
			return true
		}
	}
	return false
}

// History mode "recent" answers a feed client's gap: the newest messages
// under its patterns, oldest first, to members only.
func TestHistoryRecentAnswersNewestMatchingMessages(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	nodeID, memberID := mustIdentity(t), mustIdentity(t)
	groupID, group := mustOpenGroup(t, nodeID, memberID)
	node, member := mustHost(t, ctx, nodeID), mustHost(t, ctx, memberID)
	messages := &cuttingStore{SQLite: storetest.New(t)}
	server := SyncServer{Host: node, Store: messages, Group: func(want entmoot.GroupID) (*membership.Group, bool) { return group, want == groupID }}
	if err := server.Install(); err != nil {
		t.Fatal(err)
	}
	connect(t, ctx, member, node)
	timestamp := time.Now().UnixMilli()
	put := func(content string, topics ...string) {
		timestamp++
		if _, err := messages.Put(ctx, groupID, signedTopicMessage(t, memberID, group, groupID, timestamp, content, topics...)); err != nil {
			t.Fatal(err)
		}
	}
	put("cell 1", "world/hello/1,1")
	put("elsewhere", "world/hello/9,9")
	put("cell 2", "world/hello/1,1")
	put("signal", "world/signal/me")
	put("cell 3", "world/hello/1,1")
	recent := func(limit int, topics ...string) (HistorySyncResponse, error) {
		return RequestHistoryPage(ctx, member, peer.AddrInfo{ID: node.ID(), Addrs: node.Addrs()}, HistorySyncRequest{
			Version: 2, RequestID: "recent", GroupID: groupID, Mode: "recent", Topics: topics, Limit: limit,
		})
	}
	response, err := recent(3, "world/hello/1,1", "world/signal/+")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, message := range response.Messages {
		got = append(got, string(message.Content))
	}
	if want := "cell 2,signal,cell 3"; strings.Join(got, ",") != want {
		t.Fatalf("recent answered %q, want %q", strings.Join(got, ","), want)
	}
	if response.HasMore {
		t.Fatal("a complete answer says has_more")
	}
	// A store that stopped at the group's newest messages may have missed
	// older matches: the client is told so (#327).
	messages.cut.Store(true)
	if response, err := recent(3, "+/old"); err != nil || !response.HasMore {
		t.Fatalf("cut answer: has_more %v, err %v", response.HasMore, err)
	}
	messages.cut.Store(false)
	// A feed accepts 64 patterns of up to 256 bytes; a recent request must
	// carry the same set (#323).
	long := []string{"world/hello/1,1"}
	for len(long) < MaxFeedTopics {
		long = append(long, fmt.Sprintf("world/%s/%d/+", strings.Repeat("x", 120), len(long)))
	}
	if response, err := recent(1, long...); err != nil || len(response.Messages) != 1 {
		t.Fatalf("recent with %d long patterns: %d messages, err %v", len(long), len(response.Messages), err)
	}
	if _, err := recent(3, "world/#/x"); err == nil || !strings.Contains(err.Error(), string(SyncMalformed)) {
		t.Fatalf("bad pattern: err %v, want malformed", err)
	}
	outsider := mustHost(t, ctx, mustIdentity(t))
	connect(t, ctx, outsider, node)
	if _, err := RequestHistoryPage(ctx, outsider, peer.AddrInfo{ID: node.ID(), Addrs: node.Addrs()}, HistorySyncRequest{
		Version: 2, RequestID: "recent", GroupID: groupID, Mode: "recent", Topics: []string{"#"},
	}); err == nil || !strings.Contains(err.Error(), string(SyncUnauthorized)) {
		t.Fatalf("outsider: err %v, want unauthorized", err)
	}
}

var _ store.TopicMatchStore = (*store.SQLite)(nil)

// cuttingStore reports every topic match as cut short while cut is set.
type cuttingStore struct {
	*store.SQLite
	cut atomic.Bool
}

func (s *cuttingStore) LatestEncodedMatching(ctx context.Context, groupID entmoot.GroupID, patterns *topic.Set, limit int) ([][]byte, bool, error) {
	bodies, cut, err := s.SQLite.LatestEncodedMatching(ctx, groupID, patterns, limit)
	return bodies, cut || s.cut.Load(), err
}

// A live message held for a roster head this node had not synced reaches
// feeds when it is drained, as it reaches subscribers' stores: the validator
// never handed it to them (#324).
func TestDrainedQuarantineReachesFeeds(t *testing.T) {
	f := newQuarantineFixture(t)
	f.group.feeds = make(map[*liveFeed]struct{})
	f.group.feedsPerPeer = make(map[peer.ID]int)
	feed, ok := f.group.addFeed("client", mustTopicSet(t, "live"))
	if !ok {
		t.Fatal("feed refused")
	}
	newcomer := mustIdentity(t)
	f.admitAhead(t, newcomer)
	ahead := f.checkpointAhead(t)
	message := f.signedAt(t, newcomer, ahead.ID, "held, then drained")
	if got := f.ingest(t, newcomer, message); got != pubsub.ValidationIgnore {
		t.Fatalf("validation = %v, want ignore", got)
	}
	if line, _ := feed.next(); line != nil {
		t.Fatalf("a held message reached the feed before it was accepted: %q", line)
	}
	f.syncLocal(t, []membership.Checkpoint{ahead}, nil)
	if ingested, _ := f.group.DrainQuarantine(context.Background()); ingested != 1 {
		t.Fatalf("drained %d", ingested)
	}
	line, _ := feed.next()
	var frame FeedFrame
	if err := json.Unmarshal(line, &frame); err != nil {
		t.Fatalf("feed line %q: %v", line, err)
	}
	var got entmoot.Message
	if err := json.Unmarshal(frame.Message, &got); err != nil || got.ID != message.ID {
		t.Fatalf("feed delivered %q (err %v), want the drained message", frame.Message, err)
	}
}

func mustTopicSet(t *testing.T, patterns ...string) *topic.Set {
	t.Helper()
	set, err := topic.NewSet(patterns)
	if err != nil {
		t.Fatal(err)
	}
	return set
}
