package store

import (
	"context"
	"reflect"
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
