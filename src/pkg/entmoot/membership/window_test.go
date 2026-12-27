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
// leave with an old date, so a node must take only the list signed with the checkpoint,
// from whichever peer it comes.
func TestFillWindowTakesOnlyTheListSignedWithTheCheckpoint(t *testing.T) {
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
	if _, ok := f.group.SignedWindow(closing.ID); !ok {
		t.Fatal("the window was not signed with its checkpoint")
	}
	delete(f.group.windows, closing.ID) // as after signing with an older version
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
	if windows := late.ClosedWindows(); len(windows) != 1 || windows[0].ID != closing.ID {
		t.Fatalf("the late node lists %d windows", len(windows))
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
		err := late.FillWindow(closing.ID, window)
		if _, held := late.SignedWindow(closing.ID); err == nil || held {
			t.Fatalf("%s: err=%v, kept: %t; want it refused", name, err, held)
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
		if window, ok := late.SignedWindow(closing.ID); !ok || len(window.Records) != 3 {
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

// The founder can hold another record than the one an admin folded into its
// checkpoint, with the same effect on the membership. Only the admin knows, so
// only its list counts, and it corrects the founder's own view too.
func TestTheAdminThatSignedACheckpointSignsItsWindow(t *testing.T) {
	f := newFixture(t, Policy{JoinRule: JoinRuleOpen, CheckpointEvery: DefaultCheckpointEvery})
	admin, alice, carol := mustIdentity(t), mustIdentity(t), mustIdentity(t)
	for _, identity := range []*keystore.Identity{admin, alice} {
		f.tick(10)
		if _, err := f.group.SignRecord(identity, Record{Kind: KindJoin}); err != nil {
			t.Fatal(err)
		}
	}
	f.tick(10)
	policy := f.group.Policy()
	policy.Admins = append(policy.Admins, f.memberID(admin))
	if _, err := f.group.SignRecord(f.founder, Record{Kind: KindPolicy, Policy: &policy}); err != nil {
		t.Fatal(err)
	}
	f.tick(10)
	base, _, err := f.group.SignCheckpoint(f.founder, true)
	if err != nil {
		t.Fatal(err)
	}
	sealing := mustAdoptedCopy(t, base, nil)
	sealing.SetNow(f.group.now)
	record := func(actor, subject *keystore.Identity, kind Kind, atMS int64) Record {
		t.Helper()
		rec, err := SignRecord(actor, Record{GroupID: f.groupID, Kind: kind, Actor: f.info(actor), Subject: f.info(subject), Timestamp: atMS})
		if err != nil {
			t.Fatal(err)
		}
		return rec
	}
	start := base.Timestamp
	removal := record(admin, alice, KindRemove, start+10)
	carolJoins := record(carol, carol, KindJoin, start+30)
	f.tick(100)
	for group, records := range map[*Group][]Record{
		sealing: {removal, carolJoins},
		f.group: {record(alice, alice, KindLeave, start+20), carolJoins},
	} {
		for _, rec := range records {
			if _, err := group.Apply(rec); err != nil {
				t.Fatal(err)
			}
		}
	}
	closing, _, err := sealing.SignCheckpoint(admin, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.group.ApplyCheckpoint(closing); err != nil {
		t.Fatal(err)
	}
	if ok, err := f.group.SignWindow(f.founder, closing.ID); ok || !errors.Is(err, ErrNotAuthorised) {
		t.Fatalf("the founder signed the admin's window: %t, %v", ok, err)
	}
	window, ok := sealing.SignedWindow(closing.ID)
	if !ok {
		t.Fatal("the admin did not sign its window")
	}
	if err := f.group.FillWindow(closing.ID, window); err != nil {
		t.Fatal(err)
	}
	for atMS, want := range map[int64]bool{start + 9: true, start + 15: false} {
		if _, active, _ := f.group.MemberAt(f.memberID(alice), base.ID, atMS); active != want {
			t.Fatalf("on the founder's node Alice is a member %d ms in: %t, want %t", atMS-start, active, want)
		}
	}
}

// On a clock that runs behind, a join is dated after what the group holds and so
// ahead of now. What its author writes next must not be dated before it.
func TestAuthorTimeIsNotBeforeTheAuthorsJoin(t *testing.T) {
	f := newFixture(t, Policy{JoinRule: JoinRuleOpen, CheckpointEvery: DefaultCheckpointEvery})
	f.tick(1_000)
	f.join(mustIdentity(t))
	behind := f.clockMS - 500
	f.clockMS = behind
	newcomer, stranger := mustIdentity(t), mustIdentity(t)
	join, err := f.group.SignRecord(newcomer, Record{Kind: KindJoin})
	if err != nil {
		t.Fatal(err)
	}
	if join.Timestamp <= behind {
		t.Fatalf("fixture: the join is dated %d, not ahead of the clock at %d", join.Timestamp, behind)
	}
	for name, c := range map[string]struct {
		author    *keystore.Identity
		now, want int64
	}{
		"clock behind the join": {newcomer, behind, join.Timestamp},
		"clock past the join":   {newcomer, join.Timestamp + 7, join.Timestamp + 7},
		"founder":               {f.founder, behind, behind},
		"not a member":          {stranger, behind, behind},
	} {
		if got := f.group.AuthorTime(f.memberID(c.author), f.group.Canonical().ID, c.now); got != c.want {
			t.Errorf("%s: dated %d, want %d", name, got, c.want)
		}
	}
	// Once a checkpoint covers the join, citing it is enough.
	f.clockMS = join.Timestamp + 100
	f.signCheckpoint(t)
	if got := f.group.AuthorTime(f.memberID(newcomer), f.group.Canonical().ID, behind); got != behind {
		t.Errorf("at a checkpoint that lists the author: dated %d, want %d", got, behind)
	}
}

// A record can arrive between the moment a checkpoint is folded and the moment
// it applies, dated before it. The list must hold what was folded in, or no
// late node could ever use it.
func TestARecordThatArrivesWhileSigningStaysOutOfTheWindow(t *testing.T) {
	f := newFixture(t, Policy{JoinRule: JoinRuleOpen, CheckpointEvery: DefaultCheckpointEvery})
	base := f.group.Canonical()
	f.tick(10)
	late := mustIdentity(t)
	lateJoin, err := SignRecord(late, Record{GroupID: f.groupID, Kind: KindJoin, Actor: f.info(late), Subject: f.info(late), Timestamp: f.clockMS})
	if err != nil {
		t.Fatal(err)
	}
	f.tick(10)
	if _, err := f.group.SignRecord(mustIdentity(t), Record{Kind: KindJoin}); err != nil {
		t.Fatal(err)
	}
	closing, signed, err := f.group.signCheckpoint(f.founder, 0, func([]Record, int64, int) bool {
		if _, err := f.group.Apply(lateJoin); err != nil {
			t.Fatal(err)
		}
		return true
	})
	if err != nil || !signed {
		t.Fatalf("signCheckpoint: %t, %v", signed, err)
	}
	window, ok := f.group.SignedWindow(closing.ID)
	if !ok || len(window.Records) != 1 {
		t.Fatalf("the window is signed: %t, with %d records; want the one folded in", ok, len(window.Records))
	}
	other := mustAdoptedCopy(t, base, nil)
	other.SetNow(f.group.now)
	if _, err := other.ApplyCheckpoint(closing); err != nil {
		t.Fatal(err)
	}
	if err := other.FillWindow(closing.ID, window); err != nil {
		t.Fatal(err)
	}
}
