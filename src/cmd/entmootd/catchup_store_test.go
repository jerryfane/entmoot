package main

import (
	"context"
	"testing"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/canonical"
	"entmoot/pkg/entmoot/store"
)

// Catch-up syncs into policyMessageStore wrapping deferredAwareStore wrapping
// the notifying store. History sync asks that outer store whether an
// identifier was pruned; if a wrapper hides HasTombstone it fetches,
// verifies and authorizes every pruned message again on each pass.
func TestCatchUpStoreStillSeesRetentionTombstones(t *testing.T) {
	ctx := context.Background()
	messages, err := store.OpenSQLite(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = messages.Close() })
	var gid entmoot.GroupID
	gid[0] = 1
	old := entmoot.Message{GroupID: gid, Timestamp: 10, Content: []byte("pruned")}
	old.ID = canonical.MessageID(old)
	if _, err := messages.Put(ctx, gid, old); err != nil {
		t.Fatal(err)
	}
	if _, err := messages.PruneBefore(ctx, gid, 20); err != nil {
		t.Fatal(err)
	}
	catchUp := &policyMessageStore{MessageStore: deferredAwareStore{MessageStore: newNotifyingStore(messages, nil)}}
	tombstoned, err := store.HasTombstone(ctx, catchUp, gid, old.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !tombstoned {
		t.Fatal("catch-up store hides the retention tombstone of a pruned message")
	}
}
