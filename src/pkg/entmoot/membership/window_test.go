package membership

import (
	"errors"
	"slices"
	"testing"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/keystore"
)

// The records of a window decide who may be the author of an old message. The
// checkpoint does not say which they are, and members can sign a join or a
// leave with an old date, so a node must take only the list the founder signed,
// from whichever peer it comes.
func TestFillWindowTakesOnlyTheListTheFounderSigned(t *testing.T) {
	f := newFixture(t, Policy{JoinRule: JoinRuleOpen, CheckpointEvery: DefaultCheckpointEvery})
	base := f.group.Canonical()
	visitor, impostor, stayer := mustIdentity(t), mustIdentity(t), mustIdentity(t)
	record := func(identity *keystore.Identity, kind Kind, atMS int64) Record {
		t.Helper()
		rec, err := SignRecord(identity, Record{GroupID: f.groupID, Kind: kind, Actor: f.info(identity), Subject: f.info(identity), Timestamp: atMS})
		if err != nil {
			t.Fatal(err)
		}
		return rec
	}
	joined, left := record(visitor, KindJoin, 1_010), record(visitor, KindLeave, 1_020)
	f.tick(100)
	for _, rec := range []Record{joined, left, record(stayer, KindJoin, 1_030)} {
		if _, err := f.group.Apply(rec); err != nil {
			t.Fatal(err)
		}
	}
	closing, _, err := f.group.SignCheckpoint(f.founder, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := f.group.SignedWindow(closing.ID); ok {
		t.Fatal("the window is served before the founder signed it")
	}
	if _, err := f.group.SignWindow(stayer, closing.ID); !errors.Is(err, ErrNotAuthorised) {
		t.Fatalf("a member signed the window: %v", err)
	}
	if ok, err := f.group.SignWindow(f.founder, closing.ID); err != nil || !ok {
		t.Fatalf("SignWindow: %t, %v", ok, err)
	}
	served, _ := f.group.SignedWindow(closing.ID)
	if len(served.Records) != 3 {
		t.Fatalf("the founder serves %d records, want 3", len(served.Records))
	}

	root := t.TempDir()
	late, err := Adopt(root, base)
	if err != nil {
		t.Fatal(err)
	}
	late.SetNow(f.group.now)
	if _, err := late.ApplyCheckpoint(closing); err != nil {
		t.Fatal(err)
	}
	if windows := late.ClosedWindows(); len(windows) != 1 || windows[0].ID != closing.ID || late.HoldsWindow(closing.ID) {
		t.Fatalf("the late node lists %d windows; holds it: %t", len(windows), late.HoldsWindow(closing.ID))
	}
	if ok, err := late.SignWindow(f.founder, closing.ID); ok || err != nil {
		t.Fatalf("the founder signed a window from a node that lacks its records: %t, %v", ok, err)
	}

	signedBy := func(identity *keystore.Identity, records ...Record) SignedWindow {
		t.Helper()
		payload, err := windowSigningBytes(f.groupID, closing.ID, records)
		if err != nil {
			t.Fatal(err)
		}
		return SignedWindow{Records: records, Signature: identity.Sign(payload)}
	}
	stayed := served.Records[2]
	// Both lead to the same members by the same number of records.
	replaced := []Record{record(impostor, KindJoin, 1_010), record(impostor, KindLeave, 1_020), stayed}
	longer := []Record{joined, record(visitor, KindLeave, 1_029), stayed}
	for name, window := range map[string]SignedWindow{
		"nothing":                            {},
		"no signature":                       {Records: served.Records},
		"another visitor, founder's list":    {Records: replaced, Signature: served.Signature},
		"a later leave, founder's list":      {Records: longer, Signature: served.Signature},
		"a later leave, signed by a member":  signedBy(visitor, longer...),
		"without the visit":                  {Records: []Record{stayed}, Signature: served.Signature},
		"signed by the founder, incomplete":  signedBy(f.founder, joined, stayed),
		"signed by the founder, not in it":   signedBy(f.founder, joined, left, record(stayer, KindJoin, closing.Timestamp+1)),
		"signed by the founder, one changed": signedBy(f.founder, joined, left, func() Record { rec := stayed; rec.Timestamp--; return rec }()),
	} {
		if err := late.FillWindow(closing.ID, window); err == nil || late.HoldsWindow(closing.ID) {
			t.Fatalf("%s: err=%v, holds the window: %t; want it refused", name, err, late.HoldsWindow(closing.ID))
		}
	}

	member := func(identity *keystore.Identity, atMS int64) bool {
		_, active, _ := late.MemberAt(f.memberID(identity), base.ID, atMS)
		return active
	}
	if member(visitor, joined.Timestamp) {
		t.Fatal("the late node places the visitor without its records")
	}
	if err := late.FillWindow(closing.ID, SignedWindow{Records: slices.Clone(served.Records), Signature: served.Signature}); err != nil {
		t.Fatal(err)
	}
	for _, phase := range []string{"in memory", "after reopening"} {
		if phase == "after reopening" {
			if err := late.Close(); err != nil {
				t.Fatal(err)
			}
			if late, err = Open(root, f.groupID); err != nil {
				t.Fatal(err)
			}
			defer late.Close()
		}
		if window, ok := late.SignedWindow(closing.ID); !ok || len(window.Records) != 3 || !late.HoldsWindow(closing.ID) {
			t.Fatalf("%s: the window is gone or not served on", phase)
		}
		if member(visitor, joined.Timestamp-1) || !member(visitor, joined.Timestamp) || !member(visitor, left.Timestamp-1) || member(visitor, left.Timestamp) {
			t.Fatalf("%s: the visitor's membership does not run from its join to its leave", phase)
		}
	}
	if _, active, _ := late.MemberAt(entmoot.MemberID(f.memberID(impostor)), base.ID, 1_015); active {
		t.Fatal("the impostor is a member")
	}
}
