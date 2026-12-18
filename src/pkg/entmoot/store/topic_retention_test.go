package store

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/canonical"
)

func topicMsg(t *testing.T, gid entmoot.GroupID, ts time.Time, content string, topics ...string) entmoot.Message {
	t.Helper()
	m := mkMsg(t, gid, testAuthor(1, 1), ts.UnixMilli(), content)
	m.Topics = topics
	m.ID = canonical.MessageID(m)
	return m
}

func searchDocs(t *testing.T, s *SQLite, gid entmoot.GroupID, id entmoot.MessageID) int {
	t.Helper()
	db, err := s.dbFor(gid)
	if err != nil {
		t.Fatal(err)
	}
	var n int
	if err := db.QueryRow(`SELECT COUNT(*) FROM message_search_docs WHERE message_id = ?`, id[:]).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// Presence under a short rule is stored but not full-text indexed, refused
// once it is older than its rule, and pruned on time without a tombstone or a
// coverage change. A message with any topic outside the rules keeps the
// group's retention and its index, and the longest matching prefix decides.
func TestTopicRetentionStoresPrunesAndSkipsIndexing(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s, err := OpenSQLite(dir)
	if err != nil {
		t.Fatal(err)
	}
	gid := randGroupID(t)
	if err := s.SetTopicRetention(ctx, gid, []TopicRetention{
		{Prefix: "world/hello", Retention: 10 * time.Minute},
		{Prefix: "blockline/regtest1/head", Retention: 10 * time.Minute},
		{Prefix: "blockline/regtest1/", Retention: time.Hour},
	}); err != nil {
		t.Fatal(err)
	}

	now := time.Now()
	hello := topicMsg(t, gid, now, "hi", "world/hello/3,4")
	head := topicMsg(t, gid, now, "head", "blockline/regtest1/head")
	part := topicMsg(t, gid, now, "part", "blockline/regtest1/abc")
	mixed := topicMsg(t, gid, now, "mixed", "world/hello", "chat")
	plain := topicMsg(t, gid, now, "chat", "chat")
	for _, m := range []entmoot.Message{hello, head, part, mixed, plain} {
		if ok, err := s.Put(ctx, gid, m); err != nil || !ok {
			t.Fatalf("Put %q = %v, %v", m.Content, ok, err)
		}
	}
	for _, m := range []entmoot.Message{hello, head, part} {
		if n := searchDocs(t, s, gid, m.ID); n != 0 {
			t.Fatalf("%q under a short rule was indexed", m.Content)
		}
	}
	for _, m := range []entmoot.Message{mixed, plain} {
		if n := searchDocs(t, s, gid, m.ID); n != 1 {
			t.Fatalf("%q outside the rules was not indexed", m.Content)
		}
	}

	stale := topicMsg(t, gid, now.Add(-11*time.Minute), "old hi", "world/hello")
	if ok, err := s.Put(ctx, gid, stale); ok || !errors.Is(err, ErrPruned) {
		t.Fatalf("Put of expired presence = %v, %v, want ErrPruned", ok, err)
	}

	before, err := s.MessageIDsPage(ctx, gid, 0, nil, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	pruned, err := s.PruneTopicRetention(ctx, gid, now.Add(11*time.Minute))
	if err != nil || pruned != 2 {
		t.Fatalf("prune after 11m = %d, %v, want hello and head", pruned, err)
	}
	present := func(m entmoot.Message) bool {
		ok, err := s.Has(ctx, gid, m.ID)
		if err != nil {
			t.Fatal(err)
		}
		return ok
	}
	if present(hello) || present(head) || !present(part) || !present(mixed) || !present(plain) {
		t.Fatalf("after 11m: hello=%t head=%t part=%t mixed=%t plain=%t",
			present(hello), present(head), present(part), present(mixed), present(plain))
	}
	if tomb, err := s.HasTombstone(ctx, gid, hello.ID); err != nil || tomb {
		t.Fatalf("topic prune left a tombstone: %t %v", tomb, err)
	}
	after, err := s.MessageIDsPage(ctx, gid, 0, nil, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if after.CoverageFloorMS != before.CoverageFloorMS {
		t.Fatalf("topic prune moved the coverage floor from %d to %d", before.CoverageFloorMS, after.CoverageFloorMS)
	}
	if pruned, err := s.PruneTopicRetention(ctx, gid, now.Add(61*time.Minute)); err != nil || pruned != 1 || present(part) {
		t.Fatalf("prune after 61m = %d, %v, part present=%t", pruned, err, present(part))
	}
	if !present(mixed) || !present(plain) {
		t.Fatal("a message with a topic outside the rules was pruned")
	}

	// Reopening backfills missing search documents; it must not index what
	// the rules exempt.
	fresh := topicMsg(t, gid, time.Now(), "hi again", "world/hello")
	if _, err := s.Put(ctx, gid, fresh); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = OpenSQLite(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if n := searchDocs(t, s, gid, fresh.ID); n != 0 {
		t.Fatal("reopening indexed a message its topic rule exempts")
	}
	rules, err := s.TopicRetention(ctx, gid)
	if err != nil || len(rules) != 3 || rules[0].Prefix != "blockline/regtest1/head" {
		t.Fatalf("rules after reopen = %+v, %v", rules, err)
	}
}

func TestTopicRetentionRejectsBadRules(t *testing.T) {
	for name, rules := range map[string][]TopicRetention{
		"empty prefix": {{Prefix: "", Retention: time.Hour}},
		"too short":    {{Prefix: "world/", Retention: time.Second}},
		"repeated":     {{Prefix: "a", Retention: time.Hour}, {Prefix: "a", Retention: 2 * time.Hour}},
	} {
		if err := ValidateTopicRetention(rules); err == nil {
			t.Fatalf("%s: accepted", name)
		}
	}
}

// Messages kept by a longer rule or an unruled topic are older than fresh
// presence but never expire with it. However many of them there are, they
// must not fill the prune batch and keep expired presence from being
// deleted.
func TestTopicPruneIsNotStarvedByOlderKeptMessages(t *testing.T) {
	ctx := context.Background()
	s, err := OpenSQLite(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	gid := randGroupID(t)
	if err := s.SetTopicRetention(ctx, gid, []TopicRetention{
		{Prefix: "world/hello", Retention: 10 * time.Minute},
		{Prefix: "plot/", Retention: 30 * 24 * time.Hour},
	}); err != nil {
		t.Fatal(err)
	}
	start := time.Now().Add(-time.Hour)
	kept := make([]entmoot.Message, topicPruneBatch+1)
	for i := range kept {
		topics := []string{"world/hello", "chat"}
		if i%2 == 0 {
			topics = []string{"world/hello", "plot/7"}
		}
		kept[i] = topicMsg(t, gid, start.Add(time.Duration(i)*time.Millisecond), "kept", topics...)
	}
	errs := make(chan error, len(kept))
	limit := make(chan struct{}, 64)
	for _, m := range kept {
		limit <- struct{}{}
		go func() {
			_, err := s.Put(ctx, gid, m)
			<-limit
			errs <- err
		}()
	}
	for range kept {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	presence := topicMsg(t, gid, time.Now(), "hi", "world/hello")
	if _, err := s.Put(ctx, gid, presence); err != nil {
		t.Fatal(err)
	}

	pruned, err := s.PruneTopicRetention(ctx, gid, time.Now().Add(11*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if has, err := s.Has(ctx, gid, presence.ID); err != nil || has || pruned != 1 {
		t.Fatalf("prune deleted %d, expired presence present=%t (%v)", pruned, has, err)
	}
}

// A prune pass must reach messages through the ruled topics, then the
// primary key. Walking the group's time index instead reads every message
// older than the shortest rule, ruled or not, once a minute, so the pass
// grows with the store's whole history (#316).
func TestTopicPruneReadsOnlyRuledMessages(t *testing.T) {
	ctx := context.Background()
	s, err := OpenSQLite(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	gid := randGroupID(t)
	if _, err := s.Put(ctx, gid, topicMsg(t, gid, time.Now(), "kept", "blockline/plot1/x")); err != nil {
		t.Fatal(err)
	}
	db, _, err := s.dbForExisting(gid)
	if err != nil {
		t.Fatal(err)
	}
	rules := []TopicRetention{
		{Prefix: "blockline/regtest1/head", Retention: 10 * time.Minute},
		{Prefix: "blockline/regtest1/", Retention: time.Hour},
		{Prefix: "world/hello", Retention: 10 * time.Minute},
	}
	query, args := topicPruneQuery(rules, gid, time.Now())
	plan := explainQueryPlan(t, db, query, args...)
	if len(plan) == 0 || !strings.HasPrefix(plan[0], "SEARCH m USING ") || !strings.Contains(plan[0], "(message_id=?)") {
		t.Fatalf("topic prune plan = %q, want messages searched by message_id from the ruled topics", plan)
	}
}
