package store

import (
	"context"
	"database/sql"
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
	// Latest uses. Its work is bounded whatever the group's size: when the
	// patterns match many messages, it looks only at the newest
	// recentScanMessages messages of the group. cut reports that it stopped
	// there with fewer than limit matches, so older matches may exist that
	// it did not look for.
	LatestEncodedMatching(ctx context.Context, groupID entmoot.GroupID, patterns *topic.Set, limit int) (bodies [][]byte, cut bool, err error)
}

const (
	// recentIndexCandidates is how many (message, topic) rows under the
	// patterns' literal prefixes the topic index may find before the walk
	// newest first is used instead: the index answer is sorted whole.
	recentIndexCandidates = 4096
	// recentScanMessages bounds the walk newest first.
	recentScanMessages = 16384
)

// topicMatchTerms narrows patterns to idx_topic_lookup: an exact topic by
// equality, a wildcard pattern by the range of its literal prefix. narrowed
// is false when a pattern has no literal prefix ("#", "+/..."), which no
// index range covers.
func topicMatchTerms(patterns *topic.Set) (terms string, args []any, narrowed bool) {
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
			return "", nil, false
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
	parts := ranges
	if len(exact) > 0 {
		parts = append([]string{"mt.topic IN (?" + strings.Repeat(",?", len(exact)-1) + ")"}, ranges...)
	}
	return "(" + strings.Join(parts, " OR ") + ")", append(exact, rangeArgs...), true
}

// topicIndexQuery selects (message_id, topic) rows under terms, newest
// first, through idx_topic_lookup. The unary + keeps group_id from driving
// the plan; every row of a group store has the same group_id (see
// getEncodedQuery).
func topicIndexQuery(terms string) string {
	return `SELECT m.message_id, mt.topic FROM message_topics mt
		JOIN messages m ON m.message_id = mt.message_id
		WHERE +m.group_id = ? AND ` + terms + `
		ORDER BY m.timestamp_ms DESC, m.author_member_id DESC, m.message_id DESC;`
}

// topicCountQuery counts the rows topicIndexQuery would sort, up to a cap,
// from the covering index alone.
func topicCountQuery(terms string) string {
	return `SELECT count(*) FROM (SELECT 1 FROM message_topics mt WHERE ` + terms + ` LIMIT ?);`
}

// topicWalkQuery walks the group newest first through
// idx_messages_group_latest with each message's topics, so the caller can
// stop at its limit.
const topicWalkQuery = `SELECT m.message_id, mt.topic FROM messages m
	JOIN message_topics mt ON mt.message_id = m.message_id
	WHERE m.group_id = ?
	ORDER BY m.timestamp_ms DESC, m.author_member_id DESC, m.message_id DESC;`

// LatestEncodedMatching implements TopicMatchStore.
func (s *SQLite) LatestEncodedMatching(ctx context.Context, groupID entmoot.GroupID, patterns *topic.Set, limit int) ([][]byte, bool, error) {
	return s.latestEncodedMatching(ctx, groupID, patterns, limit, recentIndexCandidates, recentScanMessages)
}

func (s *SQLite) latestEncodedMatching(ctx context.Context, groupID entmoot.GroupID, patterns *topic.Set, limit, indexCandidates, scanMessages int) ([][]byte, bool, error) {
	if limit <= 0 || patterns == nil || len(patterns.Patterns()) == 0 {
		return nil, false, nil
	}
	db, exists, err := s.dbForExisting(groupID)
	if err != nil || !exists {
		return nil, false, err
	}
	terms, termArgs, narrowed := topicMatchTerms(patterns)
	walk := !narrowed
	if narrowed {
		var candidates int
		if err := db.QueryRowContext(ctx, topicCountQuery(terms), append(termArgs, indexCandidates)...).Scan(&candidates); err != nil {
			return nil, false, fmt.Errorf("store: latest matching count: %w", err)
		}
		walk = candidates >= indexCandidates
	}
	var rows *sql.Rows
	if walk {
		rows, err = db.QueryContext(ctx, topicWalkQuery, groupID[:])
	} else {
		rows, err = db.QueryContext(ctx, topicIndexQuery(terms), append([]any{groupID[:]}, termArgs...)...)
	}
	if err != nil {
		return nil, false, fmt.Errorf("store: latest matching: %w", err)
	}
	ids := make([]entmoot.MessageID, 0, limit)
	seen := make(map[entmoot.MessageID]struct{}, limit)
	var previous entmoot.MessageID
	scanned := 0
	cut := false
	for len(ids) < limit && rows.Next() {
		var rawID []byte
		var name string
		if err := rows.Scan(&rawID, &name); err != nil {
			_ = rows.Close()
			return nil, false, fmt.Errorf("store: latest matching scan: %w", err)
		}
		var id entmoot.MessageID
		if len(rawID) != len(id) {
			_ = rows.Close()
			return nil, false, fmt.Errorf("store: latest matching: message id of %d bytes", len(rawID))
		}
		copy(id[:], rawID)
		if walk && id != previous {
			// The walk returns a message's topics together.
			if scanned++; scanned > scanMessages {
				cut = true
				break
			}
			previous = id
		}
		if _, ok := seen[id]; ok || !patterns.Match(name) {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, false, fmt.Errorf("store: latest matching iterate: %w", err)
	}
	_ = rows.Close()
	bodies, err := s.GetEncoded(ctx, groupID, ids)
	if err != nil {
		return nil, false, err
	}
	out := make([][]byte, 0, len(ids))
	for _, id := range ids {
		// Retention may have removed a message between the two queries.
		if body, ok := bodies[id]; ok {
			out = append(out, body)
		}
	}
	return out, cut, nil
}
