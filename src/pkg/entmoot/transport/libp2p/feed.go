package libp2ptransport

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/topic"
)

// FeedProtocol carries a group's live messages to a member that asked for
// some of its topics. A client that watches part of a large group opens a
// feed instead of subscribing to the group topic, and so receives, and
// verifies, only the messages it wants. It still publishes on the group topic.
//
// The stream carries JSON lines. The client sends a FeedRequest, and may send
// another at any time to replace its patterns; the node applies at most one
// per feedUpdateInterval. The node answers each request with {"version":1,
// "ok":true} or {"error":...} (and then closes), and otherwise sends
// {"message":<signed message>} for each live message it accepts whose topics
// match, as it accepts it. A client that does not keep up loses the oldest
// queued messages and is told {"dropped":N}; it refills from history mode
// "recent".
const FeedProtocol protocol.ID = "/entmoot/feed/1"

const (
	// MaxFeedTopics caps the patterns of one feed or "recent" request.
	MaxFeedTopics = 64
	// maxFeedRequestBytes fits MaxFeedTopics patterns of MaxMessageTopicBytes.
	maxFeedRequestBytes = 20 << 10
	feedQueueLength     = 256
	feedQueueBytes      = 8 << 20
	feedUpdateInterval  = time.Second
	feedOpenTimeout     = 10 * time.Second
	feedWriteTimeout    = 10 * time.Second
	feedMembershipCheck = 30 * time.Second
	maxFeedsPerPeer     = 4
)

type FeedRequest struct {
	Version uint8           `json:"version"`
	GroupID entmoot.GroupID `json:"group_id"`
	Topics  []string        `json:"topics"`
}

// FeedFrame is one line the node sends on a feed. Message frames are written
// directly from the bytes the node accepted; see encodeFeedMessage.
type FeedFrame struct {
	Version uint8           `json:"version,omitempty"`
	OK      bool            `json:"ok,omitempty"`
	Error   SyncErrorCode   `json:"error,omitempty"`
	Message json.RawMessage `json:"message,omitempty"`
	Dropped uint64          `json:"dropped,omitempty"`
}

// liveFeed is one open feed. The validator pushes matching message frames;
// the stream handler's writer drains them.
type liveFeed struct {
	remote   peer.ID
	patterns atomic.Pointer[topic.Set]
	wake     chan struct{}

	mu           sync.Mutex
	pending      [][]byte
	pendingBytes int
	dropped      uint64
	// controls are answers to requests, written before queued messages; a
	// final control closes the feed once written.
	controls [][]byte
	final    bool
}

func (f *liveFeed) push(frame []byte) {
	f.mu.Lock()
	for len(f.pending) > 0 && (len(f.pending) >= feedQueueLength || f.pendingBytes+len(frame) > feedQueueBytes) {
		f.pendingBytes -= len(f.pending[0])
		f.pending[0] = nil
		f.pending = f.pending[1:]
		f.dropped++
	}
	f.pending = append(f.pending, frame)
	f.pendingBytes += len(frame)
	f.mu.Unlock()
	f.signal()
}

func (f *liveFeed) control(frame FeedFrame, final bool) {
	encoded, err := json.Marshal(frame)
	if err != nil {
		return
	}
	f.mu.Lock()
	f.controls = append(f.controls, append(encoded, '\n'))
	f.final = f.final || final
	f.mu.Unlock()
	f.signal()
}

func (f *liveFeed) signal() {
	select {
	case f.wake <- struct{}{}:
	default:
	}
}

// next pops the next line to write: answers first, then a drop notice, then
// the oldest queued message. Popping one at a time keeps the rest in the
// queue, where newer messages still push the oldest out while a slow client
// reads. last reports that the line closes the feed.
func (f *liveFeed) next() (line []byte, last bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case len(f.controls) > 0:
		line = f.controls[0]
		f.controls = f.controls[1:]
		return line, f.final && len(f.controls) == 0
	case f.final:
		return nil, true
	case f.dropped > 0:
		encoded, _ := json.Marshal(FeedFrame{Dropped: f.dropped})
		f.dropped = 0
		return append(encoded, '\n'), false
	case len(f.pending) > 0:
		line = f.pending[0]
		f.pending[0] = nil
		f.pending = f.pending[1:]
		f.pendingBytes -= len(line)
		return line, false
	}
	return nil, false
}

// encodeFeedMessage frames a message's accepted bytes, compacted onto one
// line, without decoding them again.
func encodeFeedMessage(data []byte) []byte {
	var frame bytes.Buffer
	frame.Grow(len(data) + len(`{"message":}`) + 1)
	frame.WriteString(`{"message":`)
	if err := json.Compact(&frame, data); err != nil {
		return nil
	}
	frame.WriteString("}\n")
	return frame.Bytes()
}

// deliverToFeeds hands an accepted message to every feed whose patterns
// match one of its topics. It never blocks: a feed that is behind drops its
// oldest messages instead.
func (g *LiveGroup) deliverToFeeds(topics []string, data []byte) {
	g.feedsMu.RLock()
	defer g.feedsMu.RUnlock()
	var frame []byte
	for feed := range g.feeds {
		if !feed.patterns.Load().MatchAny(topics) {
			continue
		}
		if frame == nil {
			if frame = encodeFeedMessage(data); frame == nil {
				return
			}
		}
		feed.push(frame)
	}
}

func (g *LiveGroup) addFeed(remote peer.ID, patterns *topic.Set) (*liveFeed, bool) {
	g.feedsMu.Lock()
	defer g.feedsMu.Unlock()
	if g.feedsPerPeer[remote] >= maxFeedsPerPeer {
		return nil, false
	}
	feed := &liveFeed{remote: remote, wake: make(chan struct{}, 1)}
	feed.patterns.Store(patterns)
	g.feeds[feed] = struct{}{}
	g.feedsPerPeer[remote]++
	return feed, true
}

func (g *LiveGroup) removeFeed(feed *liveFeed) {
	g.feedsMu.Lock()
	defer g.feedsMu.Unlock()
	delete(g.feeds, feed)
	if g.feedsPerPeer[feed.remote]--; g.feedsPerPeer[feed.remote] <= 0 {
		delete(g.feedsPerPeer, feed.remote)
	}
}

func (r *LiveRouter) liveGroup(groupID entmoot.GroupID) *LiveGroup {
	r.groupsMu.RLock()
	defer r.groupsMu.RUnlock()
	return r.groups[groupID]
}

// handleFeed serves one feed. Only a current member may open one, as only a
// member may subscribe to the group topic, and a feed whose peer leaves the
// group is closed at the next feedMembershipCheck.
func (r *LiveRouter) handleFeed(stream network.Stream) {
	remote := stream.Conn().RemotePeer()
	reader := bufio.NewReader(stream)
	_ = stream.SetReadDeadline(time.Now().Add(feedOpenTimeout))
	_ = stream.SetWriteDeadline(time.Now().Add(feedWriteTimeout))
	refuse := func(code SyncErrorCode) {
		resetOnWriteError(stream, encodeJSONLimit(stream, FeedFrame{Version: 1, Error: code}, maxFeedRequestBytes))
		_ = stream.Close()
	}
	request, err := readFeedRequest(reader)
	if err != nil || request.Version != 1 {
		refuse(SyncMalformed)
		return
	}
	// Asked on both sides of the lookup, as in SyncServer.authorize.
	unready := r.unready != nil && r.unready()
	group := r.liveGroup(request.GroupID)
	if group == nil && (unready || r.unready != nil && r.unready()) {
		refuse(SyncInternal)
		return
	}
	if group == nil || !peerIsMember(r.host, group.cfg.Group, remote) {
		refuse(SyncUnauthorized)
		return
	}
	patterns, err := topicPatterns(request.Topics)
	if err != nil {
		refuse(SyncMalformed)
		return
	}
	feed, ok := group.addFeed(remote, patterns)
	if !ok {
		refuse(SyncResourceExhausted)
		return
	}
	defer group.removeFeed(feed)
	if err := encodeJSONLimit(stream, FeedFrame{Version: 1, OK: true}, maxFeedRequestBytes); err != nil {
		_ = stream.Reset()
		return
	}
	_ = stream.SetReadDeadline(time.Time{})
	readFailed := make(chan struct{})
	go func() {
		if !readFeedUpdates(reader, request.GroupID, feed) {
			close(readFailed)
		}
	}()
	membershipCheck := time.NewTicker(feedMembershipCheck)
	defer membershipCheck.Stop()
	writer := bufio.NewWriter(stream)
	for {
		select {
		case <-group.ctx.Done():
			_ = stream.Close()
			return
		case <-readFailed:
			_ = stream.Reset()
			return
		case <-membershipCheck.C:
			if !peerIsMember(r.host, group.cfg.Group, remote) {
				feed.control(FeedFrame{Version: 1, Error: SyncUnauthorized}, true)
			}
			continue
		case <-feed.wake:
		}
		// Each line gets its own deadline: a client that reads slowly but
		// steadily falls behind and is told what it lost, and only one that
		// stops reading is reset.
		for written := 0; ; written++ {
			var line []byte
			var last bool
			if written < feedQueueLength {
				line, last = feed.next()
			} else {
				// Let the select above see a closing group or a membership
				// check; the wake brings us back to the rest.
				feed.signal()
			}
			if line != nil {
				_ = stream.SetWriteDeadline(time.Now().Add(feedWriteTimeout))
				if _, err := writer.Write(line); err != nil {
					_ = stream.Reset()
					return
				}
			}
			if line == nil || last {
				_ = stream.SetWriteDeadline(time.Now().Add(feedWriteTimeout))
				if err := writer.Flush(); err != nil {
					_ = stream.Reset()
					return
				}
				if last {
					_ = stream.Close()
					return
				}
				break
			}
		}
	}
}

// readFeedUpdates applies the client's later requests to feed until the
// client stops writing. It reports false if the stream failed, and true if
// the client closed its side or sent a request the feed refuses (the
// refusal is queued as a final control).
func readFeedUpdates(reader *bufio.Reader, groupID entmoot.GroupID, feed *liveFeed) bool {
	applied := time.Now()
	for {
		request, err := readFeedRequest(reader)
		if errors.Is(err, io.EOF) {
			return true
		}
		if errors.Is(err, errFeedFrame) {
			feed.control(FeedFrame{Version: 1, Error: SyncMalformed}, true)
			return true
		}
		if err != nil {
			return false
		}
		patterns, err := topicPatterns(request.Topics)
		if request.Version != 1 || request.GroupID != groupID || err != nil {
			feed.control(FeedFrame{Version: 1, Error: SyncMalformed}, true)
			return true
		}
		if wait := feedUpdateInterval - time.Since(applied); wait > 0 {
			time.Sleep(wait)
		}
		feed.patterns.Store(patterns)
		applied = time.Now()
		feed.control(FeedFrame{Version: 1, OK: true}, false)
	}
}

// errFeedFrame marks a request line that is too long or not a request.
var errFeedFrame = errors.New("libp2p: malformed feed request")

// readFeedRequest reads the next non-blank line of at most
// maxFeedRequestBytes as one FeedRequest. A final line may end without a
// newline. It returns io.EOF when the client has closed its side.
func readFeedRequest(reader *bufio.Reader) (FeedRequest, error) {
	var request FeedRequest
	var line []byte
	for {
		chunk, err := reader.ReadSlice('\n')
		if len(line)+len(chunk) > maxFeedRequestBytes {
			return request, errFeedFrame
		}
		line = append(line, chunk...)
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if err != nil && (!errors.Is(err, io.EOF) || len(bytes.TrimSpace(line)) == 0) {
			return request, err
		}
		if len(bytes.TrimSpace(line)) == 0 {
			line = line[:0]
			continue
		}
		break
	}
	decoder := json.NewDecoder(bytes.NewReader(line))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil || len(bytes.TrimSpace(line[decoder.InputOffset():])) != 0 {
		return request, errFeedFrame
	}
	return request, nil
}
