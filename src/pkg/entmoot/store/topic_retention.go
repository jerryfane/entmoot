package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"entmoot/pkg/entmoot"
)

// TopicRetention keeps messages whose topics start with Prefix for Retention
// on this node when that is shorter than the group's retention; the group's
// retention still applies on top, so a rule cannot keep messages longer.
// Rules are node-local: they live in the group's own database, travel
// nowhere, and each node that keeps a group's history applies its own.
//
// A message is held to its rules only when every one of its topics matches a
// rule; it then lives as long as the longest of them. Among rules matching a
// topic, the longest prefix decides. A message under a rule shorter than
// unindexedBelow is not full-text indexed.
type TopicRetention struct {
	Prefix    string        `json:"prefix"`
	Retention time.Duration `json:"retention"`
}

const (
	// MinTopicRetention bounds how short a rule may be: history reads must
	// still find the last minute of presence.
	MinTopicRetention = time.Minute
	// unindexedBelow is the retention under which a message is not
	// full-text indexed: nobody searches presence, and the search document
	// and its index are about half the bytes a message writes.
	unindexedBelow = 24 * time.Hour
	// topicPruneBatch bounds how many messages one prune pass deletes, so
	// a backlog never holds the group's connection for long.
	topicPruneBatch = 5000
	// topicRulesReload is how long a process trusts its cached rules before
	// reading them again, so a rule changed by another process (the CLI)
	// applies within it.
	topicRulesReload = time.Minute
)

type topicRules struct {
	rules    []TopicRetention // sorted by descending prefix length
	loadedAt time.Time
}

// indexed reports whether a message held to a rule of this retention gets a
// full-text search document.
func indexed(retention time.Duration) bool {
	return retention >= unindexedBelow
}

// retentionFor returns how long a message with these topics lives under the
// rules, and whether the rules decide at all.
func (r topicRules) retentionFor(topics []string) (time.Duration, bool) {
	if len(r.rules) == 0 || len(topics) == 0 {
		return 0, false
	}
	var longest time.Duration
	for _, topic := range topics {
		matched := false
		for _, rule := range r.rules {
			if strings.HasPrefix(topic, rule.Prefix) {
				longest = max(longest, rule.Retention)
				matched = true
				break
			}
		}
		if !matched {
			return 0, false
		}
	}
	return longest, true
}

// ValidateTopicRetention checks a rule set: non-empty, distinct prefixes and
// retentions no shorter than MinTopicRetention.
func ValidateTopicRetention(rules []TopicRetention) error {
	seen := make(map[string]struct{}, len(rules))
	for _, rule := range rules {
		if rule.Prefix == "" {
			return errors.New("store: topic retention prefix is empty")
		}
		if rule.Retention < MinTopicRetention {
			return fmt.Errorf("store: topic retention for %q is %s, minimum is %s", rule.Prefix, rule.Retention, MinTopicRetention)
		}
		if _, ok := seen[rule.Prefix]; ok {
			return fmt.Errorf("store: topic retention prefix %q is repeated", rule.Prefix)
		}
		seen[rule.Prefix] = struct{}{}
	}
	return nil
}

// SetTopicRetention replaces the group's topic rules. An empty set clears
// them. Messages already stored are not re-indexed or pruned here; the next
// PruneTopicRetention applies the rules to them.
func (s *SQLite) SetTopicRetention(ctx context.Context, groupID entmoot.GroupID, rules []TopicRetention) error {
	if err := ValidateTopicRetention(rules); err != nil {
		return err
	}
	db, err := s.dbFor(groupID)
	if err != nil {
		return err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store: begin topic retention: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `DELETE FROM topic_retention;`); err != nil {
		return fmt.Errorf("store: clear topic retention: %w", err)
	}
	for _, rule := range rules {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO topic_retention (prefix, retention_ms) VALUES (?, ?);`,
			rule.Prefix, rule.Retention.Milliseconds(),
		); err != nil {
			return fmt.Errorf("store: insert topic retention: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("store: commit topic retention: %w", err)
	}
	s.rulesMu.Lock()
	delete(s.rules, groupID)
	s.rulesMu.Unlock()
	return nil
}

// TopicRetention returns the group's topic rules, longest prefix first.
func (s *SQLite) TopicRetention(ctx context.Context, groupID entmoot.GroupID) ([]TopicRetention, error) {
	rules, err := s.topicRulesFor(ctx, groupID)
	if err != nil {
		return nil, err
	}
	return slices.Clone(rules.rules), nil
}

func (s *SQLite) topicRulesFor(ctx context.Context, groupID entmoot.GroupID) (topicRules, error) {
	now := time.Now()
	s.rulesMu.Lock()
	cached, ok := s.rules[groupID]
	s.rulesMu.Unlock()
	if ok && now.Sub(cached.loadedAt) < topicRulesReload {
		return cached, nil
	}
	db, exists, err := s.dbForExisting(groupID)
	if err != nil {
		return topicRules{}, err
	}
	loaded := topicRules{loadedAt: now}
	if exists {
		if loaded.rules, err = readTopicRetention(ctx, db); err != nil {
			return topicRules{}, err
		}
	}
	s.rulesMu.Lock()
	if s.rules == nil {
		s.rules = make(map[entmoot.GroupID]topicRules)
	}
	s.rules[groupID] = loaded
	s.rulesMu.Unlock()
	return loaded, nil
}

type queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func readTopicRetention(ctx context.Context, q queryer) ([]TopicRetention, error) {
	rows, err := q.QueryContext(ctx, `
		SELECT prefix, retention_ms FROM topic_retention
		ORDER BY length(prefix) DESC, prefix;`)
	if err != nil {
		return nil, fmt.Errorf("store: read topic retention: %w", err)
	}
	defer rows.Close()
	var rules []TopicRetention
	for rows.Next() {
		var rule TopicRetention
		var ms int64
		if err := rows.Scan(&rule.Prefix, &ms); err != nil {
			return nil, fmt.Errorf("store: scan topic retention: %w", err)
		}
		rule.Retention = time.Duration(ms) * time.Millisecond
		rules = append(rules, rule)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("store: iterate topic retention: %w", err)
	}
	return rules, nil
}

// topicPruneQuery selects up to topicPruneBatch expired messages under rules.
//
// Candidates: messages older than the shortest rule with at least one topic
// under some rule, found through the topic index (a prefix is a range of
// it), then each looked up by primary key. The unary + on group_id and
// timestamp_ms keeps the planner from walking the group's time index
// instead: that read every message older than the shortest rule, ruled or
// not, so each pass grew with the store's whole history (#316). This way a
// pass reads only ruled messages, which pruning keeps few.
//
// A candidate is expired when none of its topics keeps it: every topic's
// rule (the longest matching prefix, the first match in rules) must be
// shorter than the message's age. That is decided in the query, before
// LIMIT, so messages kept by a longer rule or an unruled topic never crowd
// expired ones out of a batch.
func topicPruneQuery(rules []TopicRetention, groupID entmoot.GroupID, now time.Time) (string, []any) {
	shortest := rules[0].Retention
	ranges := make([]string, 0, len(rules))
	var rangeArgs, caseArgs []any
	var ruleOf strings.Builder
	ruleOf.WriteString("CASE")
	for _, rule := range rules {
		shortest = min(shortest, rule.Retention)
		ranges = append(ranges, `(topic >= ? AND topic < ?)`)
		rangeArgs = append(rangeArgs, rule.Prefix, rule.Prefix+"\xff")
		ruleOf.WriteString(" WHEN t.topic >= ? AND t.topic < ? THEN ?")
		caseArgs = append(caseArgs, rule.Prefix, rule.Prefix+"\xff", rule.Retention.Milliseconds())
	}
	ruleOf.WriteString(" ELSE -1 END")
	args := append(rangeArgs, groupID[:], now.Add(-shortest).UnixMilli())
	args = append(args, caseArgs...)
	args = append(args, now.UnixMilli(), topicPruneBatch)
	return `
		SELECT m.message_id
		FROM messages m
		WHERE m.message_id IN (SELECT message_id FROM message_topics WHERE ` + strings.Join(ranges, " OR ") + `)
		  AND +m.group_id = ? AND +m.timestamp_ms < ?
		  AND NOT EXISTS (
		    SELECT 1 FROM message_topics t
		    WHERE t.message_id = m.message_id
		      AND (` + ruleOf.String() + `) NOT BETWEEN 0 AND ? - m.timestamp_ms - 1
		  )
		ORDER BY m.timestamp_ms
		LIMIT ?;`, args
}

// PruneTopicRetention deletes messages that have outlived their topic rules,
// at most topicPruneBatch per call, and returns how many it deleted. It
// leaves no tombstones and does not move the coverage floor: these messages
// are short-lived by design, a tombstone per message would outgrow the
// messages themselves, and Put refuses one that has already expired, so
// catch-up cannot bring it back.
func (s *SQLite) PruneTopicRetention(ctx context.Context, groupID entmoot.GroupID, now time.Time) (int64, error) {
	rules, err := s.topicRulesFor(ctx, groupID)
	if err != nil || len(rules.rules) == 0 {
		return 0, err
	}
	db, exists, err := s.dbForExisting(groupID)
	if err != nil || !exists {
		return 0, err
	}
	query, args := topicPruneQuery(rules.rules, groupID, now)
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return 0, fmt.Errorf("store: topic prune candidates: %w", err)
	}
	var expired [][]byte
	for rows.Next() {
		var id []byte
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			return 0, fmt.Errorf("store: topic prune scan: %w", err)
		}
		expired = append(expired, id)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return 0, fmt.Errorf("store: topic prune iterate: %w", err)
	}
	if err := rows.Close(); err != nil {
		return 0, fmt.Errorf("store: topic prune close: %w", err)
	}
	if len(expired) == 0 {
		return 0, nil
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("store: begin topic prune: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	for _, statement := range []string{
		`DELETE FROM message_topics WHERE message_id = ?;`,
		`DELETE FROM message_search_docs WHERE message_id = ?;`,
		`DELETE FROM messages WHERE message_id = ?;`,
	} {
		prepared, err := tx.PrepareContext(ctx, statement)
		if err != nil {
			return 0, fmt.Errorf("store: prepare topic prune: %w", err)
		}
		for _, id := range expired {
			if _, err := prepared.ExecContext(ctx, id); err != nil {
				_ = prepared.Close()
				return 0, fmt.Errorf("store: topic prune: %w", err)
			}
		}
		if err := prepared.Close(); err != nil {
			return 0, fmt.Errorf("store: close topic prune statement: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("store: commit topic prune: %w", err)
	}
	return int64(len(expired)), nil
}
