package libp2ptransport

import (
	"bytes"
	"os"
	"testing"

	"github.com/libp2p/go-libp2p/core/network"
)

// deadlineStream accepts the first part of an answer and then fails every
// write, as a stream does once its deadline passes mid-answer under load.
type deadlineStream struct {
	network.Stream
	accept  int
	written bytes.Buffer
	reset   bool
}

func (s *deadlineStream) Write(p []byte) (int, error) {
	n := min(len(p), s.accept-s.written.Len())
	s.written.Write(p[:n])
	if n < len(p) {
		return n, os.ErrDeadlineExceeded
	}
	return n, nil
}

func (s *deadlineStream) Reset() error {
	s.reset = true
	return nil
}

// An answer cut off by a failed write must end in a reset. Ending it with the
// handler's ordinary Close would hand the caller a truncated JSON value as if
// it were a complete answer (#272), which browser clients reported as
// "Unterminated string in JSON".
func TestSyncAnswerCutOffByAWriteErrorResetsTheStream(t *testing.T) {
	server := &SyncServer{}
	records := make([][]byte, 64)
	for i := range records {
		records[i] = bytes.Repeat([]byte{'r'}, 512)
	}
	answers := map[string]func(network.Stream){
		"membership": func(s network.Stream) {
			server.writeMembership(s, MembershipSyncResponse{Version: 1, RequestID: "req", Error: SyncMalformed})
		},
		"membership-push": func(s network.Stream) {
			server.writePush(s, MembershipPushResponse{Version: 1, RequestID: "req", Error: SyncMalformed})
		},
		"history": func(s network.Stream) {
			server.writeHistory(s, HistorySyncResponse{Version: 2, RequestID: "req", Error: SyncMalformed}, maxHistoryListBytes)
		},
		"peer-records": func(s network.Stream) {
			server.writePeerRecords(s, PeerRecordResponse{Version: 1, Records: records})
		},
	}
	for name, answer := range answers {
		t.Run(name, func(t *testing.T) {
			stream := &deadlineStream{accept: 16}
			answer(stream)
			if !stream.reset {
				t.Fatalf("answer cut off after %d bytes (%q) was not reset", stream.written.Len(), stream.written.String())
			}
		})
	}
}

// A frame over its size limit is refused before anything is written, so the
// smaller resource_exhausted answer still goes out on a healthy stream.
func TestSyncAnswerOverItsLimitStillSendsResourceExhausted(t *testing.T) {
	stream := &deadlineStream{accept: 1 << 20}
	records := make([][]byte, maxPeerRecordsPerResponse)
	for i := range records {
		records[i] = bytes.Repeat([]byte{'r'}, maxPeerRecordResponse/len(records)+1)
	}
	(&SyncServer{}).writePeerRecords(stream, PeerRecordResponse{Version: 1, Records: records})
	if stream.reset {
		t.Fatal("an oversized answer reset the stream instead of sending resource_exhausted")
	}
	var answer PeerRecordResponse
	if err := decodeJSONLimit(&stream.written, maxPeerRecordResponse, &answer); err != nil {
		t.Fatalf("decode fallback answer: %v (%q)", err, stream.written.String())
	}
	if answer.Error != SyncResourceExhausted {
		t.Fatalf("fallback error = %q, want %q", answer.Error, SyncResourceExhausted)
	}
}
