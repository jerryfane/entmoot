package store

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"entmoot/pkg/entmoot/canonical"
	"entmoot/pkg/entmoot/topic"
)

func mustTopicSet(t testing.TB, patterns ...string) *topic.Set {
	t.Helper()
	set, err := topic.NewSet(patterns)
	if err != nil {
		t.Fatal(err)
	}
	return set
}

// A client that watches a few map cells, its own signal topic and a plot
// fills a gap with the newest messages under exactly those patterns: newest
// first, once each, whatever else the group holds.
func TestLatestEncodedMatchingReturnsNewestMatchesOnce(t *testing.T) {
	ctx := context.Background()
	s, err := OpenSQLite(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	gid := randGroupID(t)
	topicsByContent := map[string][]string{}
	put := func(timestamp int64, topics ...string) {
		content := fmt.Sprintf("m%d", timestamp)
		message := mkMsg(t, gid, testAuthor(uint32(timestamp%3), byte(1+timestamp%3)), timestamp, content)
		message.Topics = topics
		message.ID = canonical.MessageID(message)
		if _, err := s.Put(ctx, gid, message); err != nil {
			t.Fatal(err)
		}
		topicsByContent[content] = topics
	}
	put(1, "world/hello/1,1")
	put(2, "world/hello/2,2")
	put(3, "world/signal/me")
	put(4, "world/signal/someone")
	put(5, "blockline/plot1/a")
	put(6, "blockline/plot1/a/deeper")
	put(7, "zone")
	put(8, "zone/x/y")
	put(9, "zones/x", "zone-a")
	put(10, "world/hello/1,1", "world/signal/me")
	put(11)
	put(12, "blockline/plot10/a")
	patterns := mustTopicSet(t, "world/hello/1,1", "world/signal/me", "blockline/plot1/+", "zone/#")
	contents := func(limit int, set *topic.Set) []string {
		t.Helper()
		bodies, _, err := s.LatestEncodedMatching(ctx, gid, set, limit)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, body := range bodies {
			message, err := decodeMessage(body)
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, string(message.Content))
		}
		return out
	}
	if got, want := contents(64, patterns), []string{"m10", "m8", "m7", "m5", "m3", "m1"}; !slices.Equal(got, want) {
		t.Fatalf("matching %v = %v, want %v", patterns.Patterns(), got, want)
	}
	if got, want := contents(3, patterns), []string{"m10", "m8", "m7"}; !slices.Equal(got, want) {
		t.Fatalf("limit 3 = %v, want %v", got, want)
	}
	if got, want := contents(64, mustTopicSet(t, "+/hello/#")), []string{"m10", "m2", "m1"}; !slices.Equal(got, want) {
		t.Fatalf("+/hello/# = %v, want %v", got, want)
	}
	all := contents(64, mustTopicSet(t, "#"))
	if len(all) != 11 || all[0] != "m12" || slices.Contains(all, "m11") {
		t.Fatalf("# = %v, want every message with a topic, newest first", all)
	}
	if got := contents(64, mustTopicSet(t, "nothing/here")); len(got) != 0 {
		t.Fatalf("unmatched pattern returned %v", got)
	}
	if bodies, _, err := s.LatestEncodedMatching(ctx, randGroupID(t), patterns, 64); err != nil || len(bodies) != 0 {
		t.Fatalf("unknown group: %d bodies, err %v", len(bodies), err)
	}
}

// The narrowed query must reach rows through idx_topic_lookup: planned by
// group_id or by recency it reads the whole group on every request.
func TestLatestEncodedMatchingSearchesTopicIndex(t *testing.T) {
	ctx := context.Background()
	s, err := OpenSQLite(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	gid := randGroupID(t)
	if _, err := s.Put(ctx, gid, mkMsg(t, gid, testAuthor(1, 1), 1000, "planned")); err != nil {
		t.Fatal(err)
	}
	db, _, err := s.dbForExisting(gid)
	if err != nil {
		t.Fatal(err)
	}
	patterns := []string{"world/signal/me", "world/bye", "blockline/plot1/+", "blockline/community1/head"}
	for x := range 3 {
		for z := range 3 {
			patterns = append(patterns, fmt.Sprintf("world/hello/%d,%d", x, z))
		}
	}
	terms, args, narrowed := topicMatchTerms(mustTopicSet(t, patterns...))
	if !narrowed {
		t.Fatal("patterns with literal prefixes were not narrowed")
	}
	plan := explainQueryPlan(t, db, topicIndexQuery(terms), append([]any{gid[:]}, args...)...)
	joined := strings.Join(plan, "\n")
	if !strings.Contains(joined, "idx_topic_lookup") {
		t.Fatalf("plan does not search idx_topic_lookup:\n%s", joined)
	}
	for _, step := range plan {
		if strings.HasPrefix(step, "SCAN ") {
			t.Fatalf("plan scans a table:\n%s", joined)
		}
	}
	count := strings.Join(explainQueryPlan(t, db, topicCountQuery(terms), append(args, 10)...), "\n")
	if !strings.Contains(count, "COVERING INDEX idx_topic_lookup") {
		t.Fatalf("candidate count does not read only idx_topic_lookup:\n%s", count)
	}
	// The walk must stream newest first so it can stop at its limit: a sort
	// would read the whole group first.
	walk := strings.Join(explainQueryPlan(t, db, topicWalkQuery, gid[:]), "\n")
	if !strings.Contains(walk, "idx_messages_group_latest") || strings.Contains(walk, "TEMP B-TREE") {
		t.Fatalf("walk plan does not stream idx_messages_group_latest:\n%s", walk)
	}
}

// Work per request is bounded whatever the group's size (#322). Patterns
// that match many messages walk only the newest scan-cap messages; patterns
// with few candidates go through the topic index and reach any age.
func TestLatestEncodedMatchingBoundsItsWork(t *testing.T) {
	ctx := context.Background()
	s, err := OpenSQLite(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	gid := randGroupID(t)
	put := func(timestamp int64, topics ...string) {
		message := mkMsg(t, gid, testAuthor(1, 1), timestamp, fmt.Sprintf("m%d", timestamp))
		message.Topics = topics
		message.ID = canonical.MessageID(message)
		if _, err := s.Put(ctx, gid, message); err != nil {
			t.Fatal(err)
		}
	}
	put(1, "rare/old")
	for timestamp := int64(2); timestamp <= 40; timestamp++ {
		put(timestamp, fmt.Sprintf("world/hello/%d", timestamp%5))
	}
	const indexCap, scanCap = 8, 16
	// cut must say when the walk stopped short (#327): the answer then may
	// miss older matches, and the client is told so through has_more.
	count := func(limit int, wantCut bool, patterns ...string) int {
		t.Helper()
		bodies, cut, err := s.latestEncodedMatching(ctx, gid, mustTopicSet(t, patterns...), limit, indexCap, scanCap)
		if err != nil {
			t.Fatal(err)
		}
		if cut != wantCut {
			t.Fatalf("%v limit %d: cut %v, want %v", patterns, limit, cut, wantCut)
		}
		return len(bodies)
	}
	if got := count(64, true, "world/#"); got != scanCap {
		t.Fatalf("world/# over 39 matches returned %d, want the %d the walk may scan", got, scanCap)
	}
	if got := count(4, false, "world/#"); got != 4 {
		t.Fatalf("world/# limit 4 returned %d", got)
	}
	if got := count(64, false, "rare/old"); got != 1 {
		t.Fatalf("a sparse exact topic older than the scan cap returned %d, want 1", got)
	}
	if got := count(64, true, "+/old"); got != 0 {
		t.Fatalf("a pattern without a literal prefix reached past the scan cap: %d", got)
	}
}

func BenchmarkLatestEncodedMatching(b *testing.B) {
	ctx := context.Background()
	s, err := OpenSQLite(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = s.Close() })
	gid := randGroupID(b)
	// 100k messages over 400 map cells, 200 signal topics and a plot.
	const total = 100_000
	for i := range total {
		message := mkMsg(b, gid, testAuthor(uint32(i%64), byte(1+i%64)), int64(1_000_000+i), fmt.Sprintf("m%d", i))
		switch i % 3 {
		case 0:
			message.Topics = []string{fmt.Sprintf("world/hello/%d,%d", i%20, (i/20)%20)}
		case 1:
			message.Topics = []string{fmt.Sprintf("world/signal/p%d", i%200)}
		default:
			message.Topics = []string{fmt.Sprintf("blockline/plot1/%d", i%50)}
		}
		message.ID = canonical.MessageID(message)
		if _, err := s.Put(ctx, gid, message); err != nil {
			b.Fatal(err)
		}
	}
	patterns := []string{"world/signal/p7", "world/bye", "blockline/community1/head"}
	for x := range 3 {
		for z := range 3 {
			patterns = append(patterns, fmt.Sprintf("world/hello/%d,%d", 5+x, 5+z))
		}
	}
	set := mustTopicSet(b, patterns...)
	b.ResetTimer()
	for b.Loop() {
		bodies, _, err := s.LatestEncodedMatching(ctx, gid, set, 64)
		if err != nil || len(bodies) != 64 {
			b.Fatalf("%d bodies, err %v", len(bodies), err)
		}
	}
}
