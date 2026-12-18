package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"

	"entmoot/pkg/entmoot"
)

// maxCommitBatch bounds how many messages share one transaction, so the
// writer holding the connection never keeps readers waiting long.
const maxCommitBatch = 64

// groupCommit lets concurrent Puts to one group share a transaction. Each
// message touches the same few B-tree pages (three message indexes, topics,
// search documents, the sync-state row), and in WAL mode every commit writes
// each page it changed in full, so committing messages one by one multiplies
// the bytes written for a group under load. Puts queue; the first one in
// commits everything queued so far, up to maxCommitBatch, and hands the lead to
// the next waiter if more arrived meanwhile. A lone Put commits at once, as it
// did before: nothing waits to fill a batch.
type groupCommit struct {
	mu      sync.Mutex
	pending []*putRequest
	busy    bool

	stats WriteStats
}

type putRequest struct {
	ctx     context.Context
	message entmoot.Message
	encoded []byte
	index   bool
	// done carries the lead hand-off, then the result. Never more than one is
	// outstanding, so a buffer of one never blocks the sender.
	done chan putResult
}

type putResult struct {
	lead     bool
	inserted bool
	err      error
}

// WriteStats counts what a group's store has committed since it was opened.
type WriteStats struct {
	// Messages counts messages inserted (duplicates excluded).
	Messages uint64
	// Transactions counts committed write transactions that inserted at least
	// one message.
	Transactions uint64
}

// WriteStats reports per-group write counts for every group written since the
// store was opened.
func (s *SQLite) WriteStats() map[entmoot.GroupID]WriteStats {
	s.mu.RLock()
	commits := make(map[entmoot.GroupID]*groupCommit, len(s.commits))
	for id, commit := range s.commits {
		commits[id] = commit
	}
	s.mu.RUnlock()
	out := make(map[entmoot.GroupID]WriteStats, len(commits))
	for id, commit := range commits {
		commit.mu.Lock()
		out[id] = commit.stats
		commit.mu.Unlock()
	}
	return out
}

func (s *SQLite) committer(groupID entmoot.GroupID) *groupCommit {
	s.mu.RLock()
	commit, ok := s.commits[groupID]
	s.mu.RUnlock()
	if ok {
		return commit
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if commit, ok := s.commits[groupID]; ok {
		return commit
	}
	if s.commits == nil {
		s.commits = make(map[entmoot.GroupID]*groupCommit)
	}
	commit = new(groupCommit)
	s.commits[groupID] = commit
	return commit
}

// put queues one message and returns once it is committed. A waiter cannot
// leave early when its context ends, because the lead may be handed to it;
// its context is checked when its batch starts instead.
func (c *groupCommit) put(ctx context.Context, db *sql.DB, message entmoot.Message, encoded []byte, index bool) (bool, error) {
	request := &putRequest{ctx: ctx, message: message, encoded: encoded, index: index, done: make(chan putResult, 1)}
	c.mu.Lock()
	c.pending = append(c.pending, request)
	if c.busy {
		c.mu.Unlock()
		result := <-request.done
		if !result.lead {
			return result.inserted, result.err
		}
		c.mu.Lock()
	} else {
		c.busy = true
	}
	// This request leads, and is first in the queue.
	n := min(len(c.pending), maxCommitBatch)
	batch := c.pending[:n:n]
	c.pending = c.pending[n:]
	c.mu.Unlock()

	results, transactions, inserted := commitBatch(db, message.GroupID, batch)

	c.mu.Lock()
	c.stats.Messages += inserted
	c.stats.Transactions += transactions
	if len(c.pending) > 0 {
		c.pending[0].done <- putResult{lead: true}
	} else {
		c.busy = false
		c.pending = nil
	}
	c.mu.Unlock()
	for i, waiter := range batch[1:] {
		waiter.done <- results[i+1]
	}
	return results[0].inserted, results[0].err
}

// commitBatch stores batch in one transaction. If one message's insert fails
// for any reason other than being refused as pruned, it stores each message
// in a transaction of its own instead, so every caller gets the outcome it
// would have had alone. If the transaction itself fails (begin, the group's
// sync row, commit: typically a lock another process holds past the busy
// timeout), that is every message's outcome: retrying each alone would only
// wait out the timeout once per message (#303).
func commitBatch(db *sql.DB, groupID entmoot.GroupID, batch []*putRequest) ([]putResult, uint64, uint64) {
	results := make([]putResult, len(batch))
	if len(batch) > 1 {
		inserted, retryAlone, err := commitTogether(db, groupID, batch, results)
		if !retryAlone {
			if err != nil {
				for i := range results {
					if results[i].err == nil {
						results[i] = putResult{err: err}
					}
				}
				return results, 0, 0
			}
			transactions := uint64(0)
			if inserted > 0 {
				transactions = 1
			}
			return results, transactions, inserted
		}
		clear(results)
	}
	var transactions, inserted uint64
	for i, request := range batch {
		results[i] = commitAlone(db, groupID, request)
		if results[i].inserted {
			transactions++
			inserted++
		}
	}
	return results, transactions, inserted
}

// commitTogether reports retryAlone when one message's insert failed, and a
// failure of the transaction itself as err.
func commitTogether(db *sql.DB, groupID entmoot.GroupID, batch []*putRequest, results []putResult) (inserted uint64, retryAlone bool, err error) {
	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return 0, false, fmt.Errorf("store: begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := ensureGroupSyncStateTx(ctx, tx, groupID); err != nil {
		return 0, false, err
	}
	for i, request := range batch {
		if err := request.ctx.Err(); err != nil {
			results[i].err = err
			continue
		}
		ok, err := putTx(ctx, tx, request.message, request.encoded, request.index)
		if errors.Is(err, ErrPruned) {
			results[i].err = err
			continue
		}
		if err != nil {
			return 0, true, nil
		}
		results[i].inserted = ok
		if ok {
			inserted++
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, false, fmt.Errorf("store: commit: %w", err)
	}
	return inserted, false, nil
}

func commitAlone(db *sql.DB, groupID entmoot.GroupID, request *putRequest) putResult {
	ctx := request.ctx
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return putResult{err: fmt.Errorf("store: begin tx: %w", err)}
	}
	defer func() { _ = tx.Rollback() }()
	if err := ensureGroupSyncStateTx(ctx, tx, groupID); err != nil {
		return putResult{err: err}
	}
	inserted, err := putTx(ctx, tx, request.message, request.encoded, request.index)
	if err != nil {
		return putResult{err: err}
	}
	if err := tx.Commit(); err != nil {
		return putResult{err: fmt.Errorf("store: commit: %w", err)}
	}
	return putResult{inserted: inserted}
}
