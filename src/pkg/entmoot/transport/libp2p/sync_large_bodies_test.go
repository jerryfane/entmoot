package libp2ptransport

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/libp2p/go-libp2p/core/peer"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/membership"
	"entmoot/pkg/entmoot/merkle"
	"entmoot/pkg/entmoot/signing"
	"entmoot/pkg/entmoot/store/storetest"
)

// Bodies are batched by item count, so a group of large messages used to build
// a page above the response cap. The keeper then refused the whole page, the
// client retried the identical request, and no message ever transferred: a
// single region of large messages blocked the entire group forever.
func TestHistoryTransfersMessagesTooLargeForAFullBatch(t *testing.T) {
	f := newSnapshotLifecycleFixture(t)
	group := f.groups[0]
	const bodies = 80
	// 8 KiB of content puts a 64-item batch over the 384 KiB page cap.
	payload := bytes.Repeat([]byte("p"), 8<<10)
	for sequence := 3; sequence < 3+bodies; sequence++ {
		f.addLargeMessage(t, group, sequence, payload)
	}
	server := &SyncServer{
		Host: f.serverHost, Store: f.store,
		Group: func(id entmoot.GroupID) (*membership.Group, bool) { g, ok := f.membership[id]; return g, ok },
	}
	if err := server.Install(); err != nil {
		t.Fatal(err)
	}
	destination := storetest.New(t)
	defer destination.Close()
	validate := func(message entmoot.Message, _ *merkle.Proof) error {
		return signing.VerifyMessage(message, message.Author)
	}
	state := new(HistorySyncState)
	keepers := []peer.AddrInfo{f.remote}

	inserted := 0
	for pass := 0; pass < 12 && inserted < len(f.ids[group]); pass++ {
		item := SyncFromKeepers(f.ctx, f.client, group, keepers, destination, validate, state)[0]
		if item.Err != nil {
			t.Fatalf("pass %d: %v", pass, item.Err)
		}
		inserted += item.Inserted
	}
	if inserted != len(f.ids[group]) {
		t.Fatalf("inserted %d of %d large messages", inserted, len(f.ids[group]))
	}
	for _, id := range f.ids[group] {
		present, err := destination.Has(f.ctx, group, id)
		if err != nil || !present {
			t.Fatalf("missing message %s: %v", id, err)
		}
	}
}

// A truncated page must say so, so the client knows identifiers are outstanding
// rather than treating the request as fully answered.
func TestHistoryBodyPageReportsTruncation(t *testing.T) {
	f := newSnapshotLifecycleFixture(t)
	group := f.groups[0]
	payload := bytes.Repeat([]byte("q"), 8<<10)
	for sequence := 3; sequence < 3+maxHistoryBodyItems; sequence++ {
		f.addLargeMessage(t, group, sequence, payload)
	}
	server := &SyncServer{
		Host: f.serverHost, Store: f.store,
		Group: func(id entmoot.GroupID) (*membership.Group, bool) { g, ok := f.membership[id]; return g, ok },
	}
	if err := server.Install(); err != nil {
		t.Fatal(err)
	}
	requested := f.ids[group][:maxHistoryBodyItems]
	response, err := RequestHistoryPage(f.ctx, f.client, f.remote, HistorySyncRequest{
		Version: 2, RequestID: "bodies-truncation", GroupID: group, Mode: "bodies", IDs: requested,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(response.Messages) == 0 || len(response.Messages) >= len(requested) {
		t.Fatalf("served %d of %d bodies, want a non-empty prefix", len(response.Messages), len(requested))
	}
	if !response.HasMore {
		t.Fatal("truncated body page did not report HasMore")
	}
	if size := encodedJSONSize(response); size > maxHistoryBodyBytes {
		t.Fatalf("served page is %d bytes, cap is %d", size, maxHistoryBodyBytes)
	}
}

// Bodies are sent as the store holds them and sized by their length. Encoding
// the page must not grow them, as HTML escaping would (one '<' becomes
// "\u003c"): a page budgeted to fit would then go over the cap and come back
// refused, so messages like these would never transfer.
func TestHistoryBodyPageWithHTMLCharactersFitsItsBudget(t *testing.T) {
	f := newSnapshotLifecycleFixture(t)
	group := f.groups[0]
	topic := strings.Repeat("<&>", 2<<10)
	for sequence := 3; sequence < 3+maxHistoryBodyItems; sequence++ {
		f.addMessageWithTopic(t, group, sequence, topic, []byte("html"))
	}
	server := &SyncServer{
		Host: f.serverHost, Store: f.store,
		Group: func(id entmoot.GroupID) (*membership.Group, bool) { g, ok := f.membership[id]; return g, ok },
	}
	if err := server.Install(); err != nil {
		t.Fatal(err)
	}
	requested := f.ids[group][:maxHistoryBodyItems]
	response, err := RequestHistoryPage(f.ctx, f.client, f.remote, HistorySyncRequest{
		Version: 2, RequestID: "bodies-html", GroupID: group, Mode: "bodies", IDs: requested,
	})
	if err != nil {
		t.Fatal(err)
	}
	if response.Error != "" || len(response.Messages) == 0 || !response.HasMore {
		t.Fatalf("served %d of %d bodies, error %q, has_more %t; want a truncated page", len(response.Messages), len(requested), response.Error, response.HasMore)
	}
	// The fixture's own first messages carry another topic.
	html := 0
	for _, message := range response.Messages {
		if err := signing.VerifyMessage(message, message.Author); err != nil {
			t.Fatalf("served message %s does not verify: %v", message.ID, err)
		}
		if len(message.Topics) == 1 && message.Topics[0] == topic {
			html++
		}
	}
	if html == 0 {
		t.Fatal("no message with HTML characters in its topic was served intact")
	}
}

func (f *snapshotLifecycleFixture) addLargeMessage(t *testing.T, groupID entmoot.GroupID, sequence int, payload []byte) {
	t.Helper()
	f.addMessageWithTopic(t, groupID, sequence, "bulk", payload)
}

func (f *snapshotLifecycleFixture) addMessageWithTopic(t *testing.T, groupID entmoot.GroupID, sequence int, topic string, payload []byte) {
	t.Helper()
	signer, err := signing.NewLocalSigner(mustNodeInfo(t, f.founder.PublicKey), f.founder)
	if err != nil {
		t.Fatal(err)
	}
	head := f.head(groupID)
	message, err := signer.SignMessage(f.ctx, entmoot.Message{
		Version: 2, GroupID: groupID, Timestamp: int64(20_000 + sequence),
		Topics:     []string{topic},
		Content:    append([]byte(fmt.Sprintf("large-%d-", sequence)), payload...),
		RosterHead: &head,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.Put(f.ctx, groupID, message); err != nil {
		t.Fatal(err)
	}
	f.ids[groupID] = append(f.ids[groupID], message.ID)
}
