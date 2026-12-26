package libp2ptransport

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"
	"testing"

	"entmoot/pkg/entmoot/keystore"
	"entmoot/pkg/entmoot/membership"
	"github.com/libp2p/go-libp2p/core/network"
)

// A checkpoint names every member, so at some size it no longer fits an answer.
// A node that is a checkpoint behind must still catch up.
func TestPullFollowsAGroupWhoseCheckpointFitsNoAnswer(t *testing.T) {
	joiners := make([]*keystore.Identity, 40)
	for i := range joiners {
		joiners[i] = mustIdentity(t)
	}
	p := newMembershipSyncPair(t, joiners...)
	client := p.adoptClient(t)
	first, _, err := p.group.SignCheckpoint(p.founder, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.ApplyCheckpoint(first); err != nil {
		t.Fatal(err)
	}
	second, _, err := p.group.SignCheckpoint(p.founder, true)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(second)
	if err != nil {
		t.Fatal(err)
	}
	p.server.membershipLimit = len(encoded) / 2
	request := MembershipSyncRequest{Version: 1, RequestID: "one", GroupID: p.groupID,
		HaveSequence: first.Sequence, HaveCheckpoint: first.ID, Limit: maxMembershipRecords}
	if _, err := RequestMembership(p.ctx, p.clientHost, p.remote, request); err == nil || !strings.Contains(err.Error(), string(SyncResourceExhausted)) {
		t.Fatalf("fixture: the whole checkpoint fits: %v", err)
	}

	if _, _, complete, err := FetchMembership(p.ctx, p.clientHost, p.remote, client, p.clientMemberID); err != nil || !complete {
		t.Fatalf("pull: complete %t, %v", complete, err)
	}
	if client.Canonical().ID != second.ID {
		t.Fatalf("stopped at checkpoint %d, the group is at %d", client.Canonical().Sequence, second.Sequence)
	}
}

// Older nodes refuse a request with a field they do not know, and cannot name
// it in their answer.
func TestMembershipRequestFallsBackForOlderNodes(t *testing.T) {
	p := newMembershipSyncPair(t)
	client := p.adoptClient(t)
	want, _, err := p.group.SignCheckpoint(p.founder, true)
	if err != nil {
		t.Fatal(err)
	}
	current := p.server.handleMembership
	p.serverHost.SetStreamHandler(MembershipProtocol, func(stream network.Stream) {
		request, err := io.ReadAll(stream)
		if err != nil || bytes.Contains(request, []byte("deltas")) {
			p.server.writeMembership(stream, MembershipSyncResponse{Version: 1, Error: SyncMalformed})
			_ = stream.Close()
			return
		}
		current(&replayedStream{Stream: stream, request: bytes.NewReader(request)})
	})
	if _, _, complete, err := FetchMembership(p.ctx, p.clientHost, p.remote, client, p.clientMemberID); err != nil || !complete {
		t.Fatalf("pull: complete %t, %v", complete, err)
	}
	if client.Canonical().ID != want.ID {
		t.Fatal("did not follow an older node")
	}
}

// Every checkpoint in an answer costs the caller a verification of the whole
// group, however small its delta is.
func TestPullRefusesMoreCheckpointsThanItAskedFor(t *testing.T) {
	p := newMembershipSyncPair(t)
	client := p.adoptClient(t)
	p.serverHost.SetStreamHandler(MembershipProtocol, func(stream network.Stream) {
		defer stream.Close()
		var request MembershipSyncRequest
		if err := decodeJSONLimit(stream, maxSyncRequestBytes, &request); err != nil {
			return
		}
		p.server.writeMembership(stream, MembershipSyncResponse{Version: 1, RequestID: request.RequestID, GroupID: request.GroupID,
			Deltas: make([]membership.CheckpointDelta, maxMembershipCheckpoints+1)})
	})
	if _, _, _, err := FetchMembership(p.ctx, p.clientHost, p.remote, client, p.clientMemberID); err == nil || !strings.Contains(err.Error(), "more than") {
		t.Fatalf("pull: %v", err)
	}
}

type replayedStream struct {
	network.Stream
	request io.Reader
}

func (s *replayedStream) Read(p []byte) (int, error) { return s.request.Read(p) }
