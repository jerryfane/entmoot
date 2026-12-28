package mailbox

import (
	"context"
	"errors"
	"os"
	"slices"
	"testing"
	"time"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/canonical"
	"entmoot/pkg/entmoot/events"
	"entmoot/pkg/entmoot/store"
	"entmoot/pkg/entmoot/store/storetest"
)

func TestPullAndAckCursor(t *testing.T) {
	ctx := context.Background()
	st := storetest.New(t)
	gid := groupID(1)
	for i := 1; i <= 3; i++ {
		if _, err := st.Put(ctx, message(gid, int64(i)).GroupID, message(gid, int64(i))); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}
	svc := newTestService(t, st, nil)

	page, err := svc.Pull(ctx, gid, "ios-1", 2)
	if err != nil {
		t.Fatalf("Pull: %v", err)
	}
	if page.Count != 2 {
		t.Fatalf("Pull count = %d, want 2", page.Count)
	}
	if err := svc.AckCursor(gid, "ios-1", page.NextCursor); err != nil {
		t.Fatalf("AckCursor: %v", err)
	}
	count, err := svc.UnreadCount(ctx, gid, "ios-1")
	if err != nil {
		t.Fatalf("UnreadCount: %v", err)
	}
	if count != 1 {
		t.Fatalf("UnreadCount = %d, want 1", count)
	}

	page, err = svc.Pull(ctx, gid, "ios-1", 0)
	if err != nil {
		t.Fatalf("Pull after ack: %v", err)
	}
	if page.Count != 1 || page.Messages[0].TimestampMS != 3 {
		t.Fatalf("Pull after ack = %+v, want only timestamp 3", page.Messages)
	}
}

func TestPullRejectsEmptyClient(t *testing.T) {
	svc := newTestService(t, storetest.New(t), nil)
	if _, err := svc.Pull(context.Background(), groupID(1), "", 0); !errors.Is(err, ErrInvalidClient) {
		t.Fatalf("Pull without a client: %v, want ErrInvalidClient", err)
	}
}

func TestHistoryLimitZeroReturnsEmptyPage(t *testing.T) {
	ctx := context.Background()
	st := storetest.New(t)
	gid := groupID(1)
	for i := 1; i <= 3; i++ {
		if _, err := st.Put(ctx, message(gid, int64(i)).GroupID, message(gid, int64(i))); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}
	svc := newTestService(t, st, nil)

	history, err := svc.History(ctx, gid, 0)
	if err != nil {
		t.Fatalf("History: %v", err)
	}
	if history.Count != 0 || len(history.Messages) != 0 {
		t.Fatalf("history count/messages = %d/%d, want empty page", history.Count, len(history.Messages))
	}
}

func TestHistoryReturnsLatestTopologicalPage(t *testing.T) {
	ctx := context.Background()
	st := storetest.New(t)
	gid := groupID(1)
	parent := message(gid, 100)
	parent.Content = []byte("parent")
	parent.ID = canonical.MessageID(parent)
	child := message(gid, 50)
	child.Content = []byte("child")
	child.Parents = []entmoot.MessageID{parent.ID}
	child.ID = canonical.MessageID(child)
	for _, msg := range []entmoot.Message{child, parent} {
		if _, err := st.Put(ctx, msg.GroupID, msg); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}
	svc := newTestService(t, st, nil)

	history, err := svc.History(ctx, gid, 2)
	if err != nil {
		t.Fatalf("History: %v", err)
	}
	if got := []string{history.Messages[0].Content, history.Messages[1].Content}; got[0] != "parent" || got[1] != "child" {
		t.Fatalf("history contents = %q, want parent, child", got)
	}

	history, err = svc.History(ctx, gid, 1)
	if err != nil {
		t.Fatalf("History limited: %v", err)
	}
	if history.Count != 1 || history.Messages[0].Content != "parent" {
		t.Fatalf("limited history = %+v, want parent", history.Messages)
	}
}

func TestSearchReturnsNewestFirstWithoutAdvancingCursor(t *testing.T) {
	ctx := context.Background()
	st := storetest.New(t)
	gid := groupID(1)
	old := messageWithContent(gid, 1, "mars policy limits old", "ops")
	mid := messageWithContent(gid, 2, "mars policy limits middle", "chat")
	newest := messageWithContent(gid, 3, "mars policy limits newest", "ops")
	missing := messageWithContent(gid, 4, "mars policy only", "ops")
	for _, msg := range []entmoot.Message{old, mid, newest, missing} {
		if _, err := st.Put(ctx, msg.GroupID, msg); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}
	svc := newTestService(t, st, nil)
	if err := svc.AckCursorContext(ctx, gid, "ios-1", Cursor{MessageID: mid.ID, TimestampMS: mid.Timestamp}); err != nil {
		t.Fatalf("AckCursorContext: %v", err)
	}

	result, err := svc.Search(ctx, gid, "policy limits", 2, nil, "")
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if result.Query != "policy limits" || result.Count != 2 || len(result.Results) != 2 {
		t.Fatalf("search result = %+v, want two normalized hits", result)
	}
	if !result.HasMore || result.NextCursorBoundary == nil {
		t.Fatalf("search has_more/cursor = %v/%v, want cursor", result.HasMore, result.NextCursorBoundary)
	}
	if got := []string{result.Results[0].Message.Content, result.Results[1].Message.Content}; got[0] != "mars policy limits newest" || got[1] != "mars policy limits middle" {
		t.Fatalf("search contents = %q, want newest,middle", got)
	}

	next, err := svc.Search(ctx, gid, "policy limits", 2, result.NextCursorBoundary, "")
	if err != nil {
		t.Fatalf("Search next: %v", err)
	}
	if next.HasMore || len(next.Results) != 1 || next.Results[0].Message.Content != "mars policy limits old" {
		t.Fatalf("next search = %+v, want old only", next)
	}

	topic, err := svc.Search(ctx, gid, "policy limits", 10, nil, "ops")
	if err != nil {
		t.Fatalf("Search topic: %v", err)
	}
	if len(topic.Results) != 2 || topic.Results[0].Message.Content != "mars policy limits newest" || topic.Results[1].Message.Content != "mars policy limits old" {
		t.Fatalf("topic search = %+v, want newest,old", topic.Results)
	}

	cursor, err := svc.CursorStatus(ctx, gid, "ios-1")
	if err != nil {
		t.Fatalf("CursorStatus: %v", err)
	}
	if cursor.Cursor.MessageID != mid.ID || cursor.Cursor.TimestampMS != mid.Timestamp {
		t.Fatalf("cursor = %+v, want unchanged mid cursor", cursor.Cursor)
	}
}

func TestMessageContextReturnsConversationWindowWithoutAdvancingCursor(t *testing.T) {
	ctx := context.Background()
	st := storetest.New(t)
	gid := groupID(1)
	old := messageWithContent(gid, 10, "old", "ops")
	target := messageWithContent(gid, 20, "target", "ops")
	newer := messageWithContent(gid, 30, "newer", "ops")
	newest := messageWithContent(gid, 40, "newest", "ops")
	otherTopic := messageWithContent(gid, 50, "other topic", "chat")
	for _, msg := range []entmoot.Message{newest, target, otherTopic, old, newer} {
		if _, err := st.Put(ctx, msg.GroupID, msg); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}
	svc := newTestService(t, st, nil)
	if err := svc.AckCursorContext(ctx, gid, "ios-1", Cursor{MessageID: target.ID, TimestampMS: target.Timestamp}); err != nil {
		t.Fatalf("AckCursorContext: %v", err)
	}

	result, err := svc.MessageContext(ctx, gid, target.ID, 1, 2, "ops")
	if err != nil {
		t.Fatalf("MessageContext: %v", err)
	}
	if result.GroupID != gid || result.MessageID != target.ID || result.TargetMessageID != target.ID {
		t.Fatalf("result ids = group %v message %v target %v, want target", result.GroupID, result.MessageID, result.TargetMessageID)
	}
	if result.Topic != "ops" || result.Before != 1 || result.After != 2 {
		t.Fatalf("result options = topic %q before %d after %d, want ops/1/2", result.Topic, result.Before, result.After)
	}
	if result.Count != 4 || len(result.Messages) != 4 {
		t.Fatalf("result count/messages = %d/%d, want 4/4", result.Count, len(result.Messages))
	}
	if got := []string{result.Messages[0].Content, result.Messages[1].Content, result.Messages[2].Content, result.Messages[3].Content}; got[0] != "old" || got[1] != "target" || got[2] != "newer" || got[3] != "newest" {
		t.Fatalf("context contents = %q, want old,target,newer,newest", got)
	}
	if result.HasMoreOlder || result.OlderCursorBoundary != nil {
		t.Fatalf("has_more_older/cursor = %v/%v, want exhausted", result.HasMoreOlder, result.OlderCursorBoundary)
	}

	cursor, err := svc.CursorStatus(ctx, gid, "ios-1")
	if err != nil {
		t.Fatalf("CursorStatus: %v", err)
	}
	if cursor.Cursor.MessageID != target.ID || cursor.Cursor.TimestampMS != target.Timestamp {
		t.Fatalf("cursor = %+v, want unchanged target cursor", cursor.Cursor)
	}

	if _, err := svc.MessageContext(ctx, gid, otherTopic.ID, 1, 1, "ops"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("topic miss err = %v, want ErrNotFound", err)
	}
}

// ackedMailbox is a mailbox whose client acknowledges what it reads.
type ackedMailbox struct {
	t   *testing.T
	gid entmoot.GroupID
	st  *store.SQLite
	svc *Service
}

func newAckedMailbox(t *testing.T) ackedMailbox {
	st := storetest.New(t)
	return ackedMailbox{t: t, gid: groupID(1), st: st, svc: newTestService(t, st, nil)}
}

func (m ackedMailbox) put(msgs ...entmoot.Message) {
	m.t.Helper()
	for _, msg := range msgs {
		if _, err := m.st.Put(context.Background(), m.gid, msg); err != nil {
			m.t.Fatalf("Put: %v", err)
		}
	}
}

func (m ackedMailbox) ack(msg entmoot.Message) {
	m.t.Helper()
	if _, err := m.svc.AckMessage(context.Background(), m.gid, "ios-1", msg.ID); err != nil {
		m.t.Fatalf("AckMessage: %v", err)
	}
}

// wantUnread reads and acknowledges one message at a time until none is left.
func (m ackedMailbox) wantUnread(want ...string) {
	m.t.Helper()
	ctx := context.Background()
	if n, err := m.svc.UnreadCount(ctx, m.gid, "ios-1"); err != nil || n != len(want) {
		m.t.Errorf("unread = %d, %v, want %d", n, err, len(want))
	}
	var got []string
	for range len(want) + 2 {
		page, err := m.svc.Pull(ctx, m.gid, "ios-1", 1)
		if err != nil {
			m.t.Fatalf("Pull: %v", err)
		}
		if page.Count == 0 {
			break
		}
		got = append(got, page.Messages[0].Content)
		if _, err := m.svc.AckMessage(ctx, m.gid, "ios-1", page.Messages[0].MessageID); err != nil {
			m.t.Fatalf("AckMessage: %v", err)
		}
	}
	if !slices.Equal(got, want) {
		m.t.Fatalf("delivered %q, want %q", got, want)
	}
}

// Messages whose date and id do not follow the order they are delivered in.
// Each must be delivered once: an ack that did not count brought them back on
// every pull.
func TestMailboxDeliversEveryMessageOnce(t *testing.T) {
	t.Run("a reply dated before its parent", func(t *testing.T) {
		m := newAckedMailbox(t)
		parent := messageWithContent(m.gid, 100, "parent")
		reply := messageWithContent(m.gid, 50, "reply")
		reply.Parents = []entmoot.MessageID{parent.ID}
		reply.ID = canonical.MessageID(reply)
		m.put(parent, reply)
		m.wantUnread("parent", "reply")
		m.wantUnread()
	})
	t.Run("the same date", func(t *testing.T) {
		m := newAckedMailbox(t)
		var want []string
		for _, content := range []string{"a", "b", "c", "d", "e", "f"} {
			msg := messageWithContent(m.gid, 100, content)
			msg.Author.EntmootPubKey = []byte("key of " + content)
			msg.ID = canonical.MessageID(msg)
			m.put(msg)
			want = append(want, content)
		}
		m.wantUnread(want...)
		m.wantUnread()
	})
}

// Sync stores older messages late. They must still be delivered.
func TestMailboxDeliversAnOlderMessageStoredLate(t *testing.T) {
	m := newAckedMailbox(t)
	live := messageWithContent(m.gid, 100, "live")
	m.put(live)
	m.ack(live)
	m.put(messageWithContent(m.gid, 50, "late"))
	m.wantUnread("late")
}

// The number in the cursor outlives the message it was taken from.
func TestMailboxContinuesWhenItsLastMessageWasPruned(t *testing.T) {
	m := newAckedMailbox(t)
	read := messageWithContent(m.gid, 10, "read")
	m.put(read, messageWithContent(m.gid, 50, "unread"))
	m.ack(read)
	if n, err := m.st.PruneBefore(context.Background(), m.gid, 20); err != nil || n != 1 {
		t.Fatalf("PruneBefore = %d, %v, want 1", n, err)
	}
	m.put(messageWithContent(m.gid, 10, "same date, stored late"))
	m.wantUnread("unread", "same date, stored late")
}

// Acknowledging again, or an earlier message, must not move the cursor back.
func TestAckOfAnEarlierMessageKeepsTheCursor(t *testing.T) {
	m := newAckedMailbox(t)
	first, second := messageWithContent(m.gid, 200, "first"), messageWithContent(m.gid, 100, "second")
	m.put(first, second, messageWithContent(m.gid, 50, "third"))
	m.ack(second)
	m.ack(second)
	m.ack(first)
	if got := m.svc.Cursor(m.gid, "ios-1"); got.MessageID != second.ID || got.TimestampMS != 100 || got.Number.Seq != 2 {
		t.Fatalf("cursor = %+v, want the second message", got)
	}
	m.wantUnread("third")
}

// Without a tombstone a pruned message can be stored again. Its new number lies
// after messages the client has not read.
func TestMailboxContinuesWhenItsLastMessageCameAgain(t *testing.T) {
	m := newAckedMailbox(t)
	read := messageWithContent(m.gid, 10, "read", "short/lived")
	m.put(read, messageWithContent(m.gid, 50, "unread"))
	m.ack(read)
	ctx := context.Background()
	if err := m.st.SetTopicRetention(ctx, m.gid, []store.TopicRetention{{Prefix: "short/", Retention: time.Minute}}); err != nil {
		t.Fatal(err)
	}
	if n, err := m.st.PruneTopicRetention(ctx, m.gid, time.Now()); err != nil || n != 1 {
		t.Fatalf("PruneTopicRetention = %d, %v, want 1", n, err)
	}
	if err := m.st.SetTopicRetention(ctx, m.gid, nil); err != nil {
		t.Fatal(err)
	}
	m.put(read)
	m.wantUnread("unread", "read")
}

// A store that was deleted and filled again gives the same numbers to other
// messages. Nothing of it was read.
func TestMailboxStartsAgainOnAReplacedStore(t *testing.T) {
	old := newAckedMailbox(t)
	read := messageWithContent(old.gid, 10, "read")
	old.put(read)
	old.ack(read)

	m := newAckedMailbox(t)
	svc, err := NewWithCursorStore(m.st, old.svc.cursors, nil)
	if err != nil {
		t.Fatal(err)
	}
	m.svc = svc
	m.put(messageWithContent(m.gid, 20, "first"), messageWithContent(m.gid, 30, "second"))
	m.wantUnread("first", "second")
}

// A store restored from a backup keeps its id and gives the numbers after the
// backup a second time. The cursor's number is then another message's.
func TestMailboxMissesNothingOnARestoredStore(t *testing.T) {
	m := newAckedMailbox(t)
	live, backup := t.TempDir(), t.TempDir()
	open := func(dir string) {
		t.Helper()
		st, err := store.OpenSQLite(dir)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })
		m.st = st
		if m.svc, err = NewWithCursorStore(st, m.svc.cursors, nil); err != nil {
			t.Fatal(err)
		}
	}
	open(live)
	m.put(messageWithContent(m.gid, 10, "one"))
	if err := m.st.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.CopyFS(backup, os.DirFS(live)); err != nil {
		t.Fatal(err)
	}
	open(live)
	three := messageWithContent(m.gid, 30, "three")
	m.put(messageWithContent(m.gid, 20, "two"), three)
	m.ack(three)

	open(backup)
	m.put(messageWithContent(m.gid, 40, "four"), messageWithContent(m.gid, 50, "five"), messageWithContent(m.gid, 60, "six"))
	m.wantUnread("one", "four", "five", "six")
}

// raceCursorStore lets another ack in between the read and the write of one.
type raceCursorStore struct {
	CursorStore
	between func()
}

func (s *raceCursorStore) ReplaceCursor(ctx context.Context, groupID entmoot.GroupID, clientID string, current, next Cursor) (bool, error) {
	if between := s.between; between != nil {
		s.between = nil
		between()
	}
	return s.CursorStore.ReplaceCursor(ctx, groupID, clientID, current, next)
}

func TestAckKeepsALaterAckThatCameInBetween(t *testing.T) {
	for _, tc := range []struct {
		name          string
		alreadyRead   int
		slow, between int
		want          []string
	}{
		{"first ack of the client", 0, 1, 2, []string{"d"}},
		{"later ack comes in between", 1, 1, 2, []string{"d"}},
		{"earlier ack comes in between", 1, 2, 1, []string{"d"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newAckedMailbox(t)
			var msgs []entmoot.Message
			for i, content := range []string{"a", "b", "c", "d"} {
				msgs = append(msgs, messageWithContent(m.gid, int64(i+1), content))
			}
			m.put(msgs...)
			if tc.alreadyRead > 0 {
				m.ack(msgs[0])
			}
			race := &raceCursorStore{CursorStore: m.svc.cursors}
			slow, err := NewWithCursorStore(m.st, race, nil)
			if err != nil {
				t.Fatal(err)
			}
			race.between = func() { m.ack(msgs[tc.between]) }
			if _, err := slow.AckMessage(context.Background(), m.gid, "ios-1", msgs[tc.slow].ID); err != nil {
				t.Fatalf("AckMessage: %v", err)
			}
			m.wantUnread(tc.want...)
		})
	}
}

// Nothing says which of these messages the client has read: the store does not
// hold the cursor's message, and it numbered all of its own on arrival.
func TestPullStartsAgainWhenTheCursorIsUnknown(t *testing.T) {
	ctx := context.Background()
	st := storetest.New(t)
	gid := groupID(1)
	for i := 1; i <= 3; i++ {
		if _, err := st.Put(ctx, message(gid, int64(i)).GroupID, message(gid, int64(i))); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}
	svc := newTestService(t, st, nil)

	if err := svc.AckCursor(gid, "ios-1", Cursor{MessageID: messageID(99), TimestampMS: 2}); err != nil {
		t.Fatal(err)
	}
	page, err := svc.Pull(ctx, gid, "ios-1", 0)
	if err != nil {
		t.Fatalf("Pull: %v", err)
	}
	if page.Count != 3 || page.Messages[0].TimestampMS != 1 || page.Messages[2].TimestampMS != 3 {
		t.Fatalf("Pull = %+v, want all three", page.Messages)
	}
	if last := page.Messages[2]; page.NextCursor.MessageID != last.MessageID || page.NextCursor.TimestampMS != last.TimestampMS {
		t.Fatalf("next cursor = %+v, want last returned message", page.NextCursor)
	}
}

func message(gid entmoot.GroupID, ts int64) entmoot.Message {
	m := entmoot.Message{
		GroupID:   gid,
		Author:    entmoot.NodeInfo{PilotNodeID: 10, EntmootPubKey: []byte("pub")},
		Timestamp: ts,
		Topics:    []string{"t"},
		Content:   []byte{byte(ts)},
	}
	m.ID = canonical.MessageID(m)
	return m
}

func messageWithContent(gid entmoot.GroupID, ts int64, content string, topics ...string) entmoot.Message {
	m := message(gid, ts)
	m.Content = []byte(content)
	m.Topics = topics
	m.ID = canonical.MessageID(m)
	return m
}

func messageID(seed byte) entmoot.MessageID {
	var id entmoot.MessageID
	id[0] = seed
	return id
}

func groupID(seed byte) entmoot.GroupID {
	var gid entmoot.GroupID
	gid[0] = seed
	return gid
}

// newTestService builds a mailbox service whose cursors live in a throwaway
// SQLite database, which is the cursor store the daemon constructs.
func newTestService(t *testing.T, st Store, sink events.Sink) *Service {
	t.Helper()
	svc, err := NewWithCursorStore(st, mustCursorStore(t), sink)
	if err != nil {
		t.Fatalf("NewWithCursorStore: %v", err)
	}
	return svc
}

// mustCursorStore opens a SQLite cursor store under the test's temp dir.
func mustCursorStore(t *testing.T) CursorStore {
	t.Helper()
	cursors, err := OpenSQLiteCursorStore(t.TempDir())
	if err != nil {
		t.Fatalf("OpenSQLiteCursorStore: %v", err)
	}
	t.Cleanup(func() { _ = cursors.Close() })
	return cursors
}
