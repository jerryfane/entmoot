package membership

import (
	"slices"
	"testing"
)

// The records a peer serves for a window decide who may be the author of an
// old message, so anything but exactly the window's records must be refused,
// and what was accepted must still be there after a restart.
func TestFillWindowTakesOnlyTheRecordsTheCheckpointCovers(t *testing.T) {
	f := newFixture(t, Policy{JoinRule: JoinRuleOpen, CheckpointEvery: DefaultCheckpointEvery})
	base := f.group.Canonical()
	visitor, stayer := mustIdentity(t), mustIdentity(t)
	sign := func(kind Kind, by int) Record {
		t.Helper()
		f.tick(10)
		identity := visitor
		if by == 1 {
			identity = stayer
		}
		rec, err := f.group.SignRecord(identity, Record{Kind: kind})
		if err != nil {
			t.Fatal(err)
		}
		return rec
	}
	joined := sign(KindJoin, 0)
	left := sign(KindLeave, 0)
	sign(KindJoin, 1)
	f.tick(10)
	closing, _, err := f.group.SignCheckpoint(f.founder, true)
	if err != nil {
		t.Fatal(err)
	}
	served := f.group.WindowRecords(closing.ID)
	if len(served) != 3 || !f.group.HoldsWindow(closing.ID) {
		t.Fatalf("the signer serves %d records, want 3; holds the window: %t", len(served), f.group.HoldsWindow(closing.ID))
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
	if windows := late.ClosedWindows(); len(windows) != 1 || windows[0].ID != closing.ID || late.HoldsWindow(closing.ID) || late.WindowRecords(closing.ID) != nil {
		t.Fatalf("the late node lists %d windows and serves %d records", len(windows), len(late.WindowRecords(closing.ID)))
	}

	otherRecord := func() Record {
		rec, err := SignRecord(visitor, Record{GroupID: f.groupID, Kind: KindJoin, Actor: f.info(visitor), Subject: f.info(visitor), Timestamp: closing.Timestamp + 1})
		if err != nil {
			t.Fatal(err)
		}
		return rec
	}()
	forged := slices.Clone(served)
	forged[0].Timestamp++
	for name, records := range map[string][]Record{
		"nothing":                  nil,
		"without the leave":        slices.DeleteFunc(slices.Clone(served), func(rec Record) bool { return rec.ID == left.ID }),
		"one twice for another":    {served[0], served[0], served[2]},
		"one more":                 append(slices.Clone(served), otherRecord),
		"one from after it":        {served[0], served[1], otherRecord},
		"a changed record":         forged,
		"the same record repeated": append(slices.Clone(served), served[0]),
	} {
		if err := late.FillWindow(closing.ID, records); err == nil || late.HoldsWindow(closing.ID) {
			t.Fatalf("%s: err=%v, holds the window: %t; want it refused", name, err, late.HoldsWindow(closing.ID))
		}
	}

	member := func(group *Group, atMS int64) bool {
		_, active, _ := group.MemberAt(f.memberID(visitor), base.ID, atMS)
		return active
	}
	if member(late, joined.Timestamp) {
		t.Fatal("the late node places the visitor without its records")
	}
	if err := late.FillWindow(closing.ID, served); err != nil {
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
		if !late.HoldsWindow(closing.ID) || len(late.WindowRecords(closing.ID)) != 3 {
			t.Fatalf("%s: holds the window: %t, serves %d records", phase, late.HoldsWindow(closing.ID), len(late.WindowRecords(closing.ID)))
		}
		if member(late, joined.Timestamp-1) || !member(late, joined.Timestamp) || !member(late, left.Timestamp-1) || member(late, left.Timestamp) {
			t.Fatalf("%s: the visitor's membership does not run from its join to its leave", phase)
		}
	}
}
