package store

import (
	"context"
	"fmt"
	"strings"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/topic"
)

// TopicMatchStore serves the newest messages under a set of topic patterns,
// for a client that watches part of a group and fills a gap after a
// reconnect.
type TopicMatchStore interface {
	// LatestEncodedMatching returns the stored encoding of at most limit
	// messages with a topic matching patterns, newest first in the order
	// Latest uses.
	LatestEncodedMatching(ctx context.Context, groupID entmoot.GroupID, patterns *topic.Set, limit int) ([][]byte, error)
}

// topicMatchQuery selects (message_id, topic) rows newest first, narrowed
// through idx_topic_lookup to the topics patterns can match: an exact topic
// by equality, a wildcard pattern by the range of its literal prefix. A
// pattern with no literal prefix ("#", "+/...") narrows nothing, so the query
// walks the group newest first instead and the caller stops at its limit.
//
// The unary + keeps group_id from driving a narrowed plan; every row of a
// group store has the same group_id (see getEncodedQuery).
func topicMatchQuery(groupID entmoot.GroupID, patterns *topic.Set) (string, []any) {
	var exact []any
	var ranges []string
	var rangeArgs []any
	for _, pattern := range patterns.Patterns() {
		segments := strings.Split(pattern, "/")
		wildcard := -1
		for i, segment := range segments {
			if segment == "+" || segment == "#" {
				wildcard = i
				break
			}
		}
		if wildcard < 0 {
			exact = append(exact, pattern)
			continue
		}
		if wildcard == 0 {
			return `SELECT m.message_id, mt.topic FROM messages m
				JOIN message_topics mt ON mt.message_id = m.message_id
				WHERE m.group_id = ?
				ORDER BY m.timestamp_ms DESC, m.author_member_id DESC, m.message_id DESC;`, []any{groupID[:]}
		}
		literal := strings.Join(segments[:wildcard], "/")
		if segments[wildcard] == "#" {
			// "a/#" matches "a" itself.
			exact = append(exact, literal)
		}
		// Every topic below literal sorts in [literal+"/", literal+"0"):
		// '0' is the byte after '/'.
		ranges = append(ranges, "(mt.topic >= ? AND mt.topic < ?)")
		rangeArgs = append(rangeArgs, literal+"/", literal+"0")
	}
	terms := ranges
	if len(exact) > 0 {
		terms = append([]string{"mt.topic IN (?" + strings.Repeat(",?", len(exact)-1) + ")"}, ranges...)
	}
	args := append(append([]any{groupID[:]}, exact...), rangeArgs...)
	return `SELECT m.message_id, mt.topic FROM message_topics mt
		JOIN messages m ON m.message_id = mt.message_id
		WHERE +m.group_id = ? AND (` + strings.Join(terms, " OR ") + `)
		ORDER BY m.timestamp_ms DESC, m.author_member_id DESC, m.message_id DESC;`, args
}

// LatestEncodedMatching implements TopicMatchStore.
func (s *SQLite) LatestEncodedMatching(ctx context.Context, groupID entmoot.GroupID, patterns *topic.Set, limit int) ([][]byte, error) {
	if limit <= 0 || patterns == nil || len(patterns.Patterns()) == 0 {
		return nil, nil
	}
	db, exists, err := s.dbForExisting(groupID)
	if err != nil || !exists {
		return nil, err
	}
	query, args := topicMatchQuery(groupID, patterns)
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("store: latest matching: %w", err)
	}
	ids := make([]entmoot.MessageID, 0, limit)
	seen := make(map[entmoot.MessageID]struct{}, limit)
	for len(ids) < limit && rows.Next() {
		var rawID []byte
		var name string
		if err := rows.Scan(&rawID, &name); err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("store: latest matching scan: %w", err)
		}
		var id entmoot.MessageID
		if len(rawID) != len(id) {
			_ = rows.Close()
			return nil, fmt.Errorf("store: latest matching: message id of %d bytes", len(rawID))
		}
		copy(id[:], rawID)
		if _, ok := seen[id]; ok || !patterns.Match(name) {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("store: latest matching iterate: %w", err)
	}
	_ = rows.Close()
	bodies, err := s.GetEncoded(ctx, groupID, ids)
	if err != nil {
		return nil, err
	}
	out := make([][]byte, 0, len(ids))
	for _, id := range ids {
		// Retention may have removed a message between the two queries.
		if body, ok := bodies[id]; ok {
			out = append(out, body)
		}
	}
	return out, nil
}
