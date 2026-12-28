package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"time"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/keystore"
	"entmoot/pkg/entmoot/membership"
	"entmoot/pkg/entmoot/merkle"
	entpolicy "entmoot/pkg/entmoot/policy"
	"entmoot/pkg/entmoot/store"
	libp2ptransport "entmoot/pkg/entmoot/transport/libp2p"
)

// policyMessageStore is shared by live publication, live receipt and history
// catch-up. Their transport validators authenticate the message before Put.
// Persist the signed message first: it is the recovery record if applying the
// policy fails or the process exits between the two writes.
type policyMessageStore struct {
	store.MessageStore
	group    *membership.Group
	policies *entpolicy.FileStore
}

func isPolicyUpdate(message entmoot.Message) bool {
	return stringMember(message.Topics, entpolicy.UpdateTopic)
}

func founderPolicyUpdate(group *membership.Group, groupID entmoot.GroupID, message entmoot.Message) (entpolicy.Update, error) {
	if message.GroupID != groupID {
		return entpolicy.Update{}, fmt.Errorf("policy update: message group mismatch")
	}
	if !bytes.Equal(message.Author.EntmootPubKey, group.Founder().EntmootPubKey) {
		return entpolicy.Update{}, fmt.Errorf("policy update: only the founder may change policy: %w", entmoot.ErrNotMember)
	}
	update, err := entpolicy.ParseUpdate(message.Content)
	if err != nil {
		return entpolicy.Update{}, err
	}
	if update.GroupID != groupID {
		return entpolicy.Update{}, fmt.Errorf("policy update: payload group mismatch")
	}
	return update, nil
}

// HasTombstone is forwarded because catch-up syncs into this wrapper: without
// it history sync sees a store that never pruned anything and fetches,
// verifies and authorizes every pruned identifier again, only for Put to
// refuse it.
func (s *policyMessageStore) HasTombstone(ctx context.Context, groupID entmoot.GroupID, id entmoot.MessageID) (bool, error) {
	return store.HasTombstone(ctx, s.MessageStore, groupID, id)
}

func (s *policyMessageStore) Put(ctx context.Context, groupID entmoot.GroupID, message entmoot.Message) (bool, error) {
	if !isPolicyUpdate(message) {
		return s.MessageStore.Put(ctx, groupID, message)
	}
	update, err := founderPolicyUpdate(s.group, groupID, message)
	if err != nil {
		return false, err
	}
	inserted, err := s.MessageStore.Put(ctx, groupID, message)
	if err != nil {
		return false, err
	}
	// ApplyUpdate arbitrates concurrent writers by sequence, then message id.
	// Stale history is still valid history, but never rolls back a newer policy
	// (including clear).
	if _, err := s.policies.ApplyUpdate(ctx, update, message.ID); err != nil {
		return inserted, fmt.Errorf("apply stored founder policy: %w", err)
	}
	return inserted, nil
}

// storeCreatePolicy sets the policy a group is created with. It is the founder's
// first policy update in the group's history, because members get a policy only
// from there. Nil is no policy.
func storeCreatePolicy(ctx context.Context, messages *policyMessageStore, founder *keystore.Identity, p *entpolicy.Policy, nowMS int64) error {
	groupID := messages.group.GroupID()
	if p == nil {
		return messages.policies.Delete(ctx, groupID)
	}
	body, err := json.Marshal(entpolicy.NewUpdate(groupID, p, nowMS, uint64(nowMS)))
	if err != nil {
		return err
	}
	message, err := signMessageAt(ctx, founder, groupID, messages.group.Canonical().ID, []string{entpolicy.UpdateTopic}, body, time.UnixMilli(nowMS))
	if err != nil {
		return err
	}
	_, err = messages.Put(ctx, groupID, message)
	return err
}

// policyUndo returns what puts a group's policy back to what it is now, so call
// it before storeCreatePolicy. It includes the sequence: with that left behind,
// creating the group again would refuse the same policy as already seen.
func policyUndo(ctx context.Context, policies *entpolicy.FileStore, groupID entmoot.GroupID) (func() error, error) {
	before, err := policies.SnapshotUpdate(ctx, groupID)
	if err != nil {
		return nil, err
	}
	return func() error {
		current, _, err := policies.Sequence(context.Background(), groupID)
		if err != nil {
			return err
		}
		_, err = policies.RestoreUpdateSnapshot(context.Background(), groupID, before, current)
		return err
	}, nil
}

// Replay before live traffic or pruning starts. This also upgrades nodes that
// already stored policy messages while the runtime lacked a consumer. Select by
// revision, not message time or traversal order; only one store write is needed.
// legacy proves the messages converted from version 0; nil when there are none.
func (r *groupRuntime) reconcilePolicyFromHistory(ctx context.Context, groupID entmoot.GroupID, group *membership.Group, legacy *merkle.Tree) error {
	var boundary *store.PageBoundary
	var newest entpolicy.Update
	var newestRevision entpolicy.Revision
	for {
		messages, err := r.store.LatestByTopicBefore(ctx, groupID, entpolicy.UpdateTopic, 128, boundary)
		if err != nil {
			return err
		}
		for _, message := range messages {
			var proof *merkle.Proof
			if message.Version == 0 && legacy != nil {
				included, err := legacy.Proof(message.ID)
				if err != nil {
					continue
				}
				proof = &included
			}
			if err := libp2ptransport.VerifyHistoricalMessageWithProof(group, message, time.Now(), proof); err != nil {
				continue
			}
			update, err := founderPolicyUpdate(group, groupID, message)
			if err != nil {
				continue
			}
			revision := entpolicy.Revision{Sequence: update.Sequence, MessageID: message.ID}
			if revision.After(newestRevision) {
				newest, newestRevision = update, revision
			}
		}
		if len(messages) < 128 {
			break
		}
		boundary = nextProfileBoundary(messages)
	}
	if newest.Sequence == 0 {
		return nil
	}
	_, err := r.policyStore.ApplyUpdate(ctx, newest, newestRevision.MessageID)
	return err
}
