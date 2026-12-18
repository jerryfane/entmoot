package store

import (
	"context"
	"database/sql"
	"reflect"
	"strings"
	"testing"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/canonical"
)

// History serving sends these bytes as the message, so each must decode to
// exactly what Get returns. Ids the group does not hold are absent rather than
// an error, and a request longer than one query's chunk returns every body.
func TestGetEncodedReturnsWhatGetDecodes(t *testing.T) {
	ctx := context.Background()
	s, err := OpenSQLite(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	gid := randGroupID(t)
	var ids []entmoot.MessageID
	for i := range getEncodedChunk + 20 {
		message := mkMsg(t, gid, testAuthor(uint32(i%3), byte(1+i%3)), int64(1000+i), "body <&> "+string(rune('a'+i%26)))
		message.Topics = []string{"world/hello"}
		message.ID = canonical.MessageID(message)
		if _, err := s.Put(ctx, gid, message); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, message.ID)
	}
	missing := entmoot.MessageID{0xff}
	request := append([]entmoot.MessageID{missing}, ids...)
	bodies, err := s.GetEncoded(ctx, gid, request)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := bodies[missing]; ok || len(bodies) != len(ids) {
		t.Fatalf("got %d bodies for %d held ids (missing id present: %t)", len(bodies), len(ids), ok)
	}
	for _, id := range ids {
		want, err := s.Get(ctx, gid, id)
		if err != nil {
			t.Fatal(err)
		}
		got, err := decodeMessage(bodies[id])
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("body of %x decodes to %+v, Get returns %+v", id[:4], got, want)
		}
	}
	other, err := s.GetEncoded(ctx, randGroupID(t), ids)
	if err != nil || len(other) != 0 {
		t.Fatalf("another group's ids: %d bodies, err %v", len(other), err)
	}
}

// A group store holds one group, so an index on group_id matches every row.
// GetEncoded must find its ids through the primary key; planned by group_id
// it read the whole group for each page, slower than one Get per id on any
// real store.
func TestGetEncodedLooksUpIDsByPrimaryKey(t *testing.T) {
	ctx := context.Background()
	s, err := OpenSQLite(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	gid := randGroupID(t)
	message := mkMsg(t, gid, testAuthor(1, 1), 1000, "planned")
	if _, err := s.Put(ctx, gid, message); err != nil {
		t.Fatal(err)
	}
	db, _, err := s.dbForExisting(gid)
	if err != nil {
		t.Fatal(err)
	}
	// A full body page. Without statistics SQLite guesses an equality on an
	// index matches about ten rows, so with this many ids it prefers the
	// group_id index unless kept from it.
	ids := []entmoot.MessageID{message.ID}
	for i := 1; len(ids) < 64; i++ {
		ids = append(ids, entmoot.MessageID{byte(i)})
	}
	args := []any{gid[:]}
	for i := range ids {
		args = append(args, ids[i][:])
	}
	plan := explainQueryPlan(t, db, getEncodedQuery(len(ids)), args...)
	if len(plan) != 1 || !strings.Contains(plan[0], "(message_id=?)") {
		t.Fatalf("GetEncoded plan = %q, want a primary-key search on message_id", plan)
	}
}

// explainQueryPlan returns the detail column of query's plan with args bound:
// SQLite plans bound parameters differently from literal values.
func explainQueryPlan(t *testing.T, db *sql.DB, query string, args ...any) []string {
	t.Helper()
	rows, err := db.QueryContext(context.Background(), "EXPLAIN QUERY PLAN "+query, args...)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var plan []string
	for rows.Next() {
		var id, parent, unused int
		var detail string
		if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
			t.Fatal(err)
		}
		plan = append(plan, detail)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return plan
}
