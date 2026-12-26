package membership

import (
	"encoding/json"
	"reflect"
	"testing"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/keystore"
)

// A node that only ever receives deltas holds the same checkpoints as the one
// that signed them, whatever moved between them.
func TestCheckpointDeltasRebuildTheChain(t *testing.T) {
	f := newFixture(t, Policy{JoinRule: JoinRuleInvite, CheckpointEvery: DefaultCheckpointEvery})
	base := f.group.Canonical()
	members := make([]*keystore.Identity, 30)
	for i := range members {
		members[i] = mustIdentity(t)
	}
	steps := []func(){
		func() {
			for _, member := range members[:20] {
				f.join(member)
			}
		},
		func() {
			for _, member := range members[20:] {
				f.join(member)
			}
		},
		func() { f.apply(f.sign(members[3], Record{Kind: KindLeave})) },
		func() {
			f.apply(f.sign(f.founder, Record{Kind: KindRemove, Subject: f.info(members[7]), Banned: true}))
			f.join(members[3])
			f.join(mustIdentity(t))
		},
		func() {}, // nobody moved
	}
	for _, step := range steps {
		step()
		f.tick(10)
		if _, _, err := f.group.SignCheckpoint(f.founder, true); err != nil {
			t.Fatal(err)
		}
	}

	other := mustAdoptedCopy(t, base, nil)
	other.SetNow(f.group.now)
	pages := 0
	for more := true; more; pages++ {
		var whole []Checkpoint
		var deltas []CheckpointDelta
		at := other.Canonical()
		whole, deltas, more = f.group.CheckpointDeltasSince(at.Sequence, at.ID, 2)
		if len(whole) != 0 || len(deltas) == 0 {
			t.Fatalf("after checkpoint %d: %d whole, %d deltas", at.Sequence, len(whole), len(deltas))
		}
		for _, delta := range deltas {
			var received CheckpointDelta
			if encoded, err := json.Marshal(delta); err != nil {
				t.Fatal(err)
			} else if err := json.Unmarshal(encoded, &received); err != nil {
				t.Fatal(err)
			}
			if applied, err := other.ApplyCheckpointDelta(received); !applied || err != nil {
				t.Fatalf("delta %d: %t, %v", delta.Checkpoint.Sequence, applied, err)
			}
			if moved := len(delta.Checkpoint.Members) + len(delta.Removed); uint64(moved) > delta.Checkpoint.Covered {
				t.Fatalf("delta %d names %d members, only %d records moved any", delta.Checkpoint.Sequence, moved, delta.Checkpoint.Covered)
			}
		}
	}
	if pages != 3 {
		t.Fatalf("5 checkpoints took %d pages of 2", pages)
	}
	want, got := f.group.CheckpointsSince(0), other.CheckpointsSince(0)
	if !reflect.DeepEqual(want, got) {
		t.Fatal("the rebuilt chain differs from the signed one")
	}
}

// The signature is over the complete membership, so a peer cannot use a delta
// to add, hide or bring back a member.
func TestForgedCheckpointDeltasAreRefused(t *testing.T) {
	f := newFixture(t, Policy{JoinRule: JoinRuleOpen, CheckpointEvery: DefaultCheckpointEvery})
	leaver := mustIdentity(t)
	f.join(leaver)
	first, _, err := f.group.SignCheckpoint(f.founder, true)
	if err != nil {
		t.Fatal(err)
	}
	f.apply(f.sign(leaver, Record{Kind: KindLeave}))
	f.join(mustIdentity(t))
	if _, _, err := f.group.SignCheckpoint(f.founder, true); err != nil {
		t.Fatal(err)
	}
	_, deltas, _ := f.group.CheckpointDeltasSince(first.Sequence, first.ID, 1)
	if len(deltas) != 1 || len(deltas[0].Removed) != 1 || len(deltas[0].Checkpoint.Members) != 1 {
		t.Fatalf("fixture: %+v", deltas)
	}
	for name, forge := range map[string]func(*CheckpointDelta){
		"member added":  func(d *CheckpointDelta) { d.Checkpoint.Members = append(d.Checkpoint.Members, f.info(mustIdentity(t))) },
		"member hidden": func(d *CheckpointDelta) { d.Checkpoint.Members = nil },
		"leave hidden":  func(d *CheckpointDelta) { d.Removed = nil },
		"founder gone": func(d *CheckpointDelta) {
			d.Removed = append([]entmoot.MemberID{f.memberID(f.founder)}, d.Removed...)
		},
	} {
		other := mustAdoptedCopy(t, first, nil)
		other.SetNow(f.group.now)
		forged := deltas[0]
		forged.Checkpoint = cloneCheckpoint(forged.Checkpoint)
		forge(&forged)
		if applied, err := other.ApplyCheckpointDelta(forged); applied || err == nil {
			t.Errorf("%s: applied %t, %v", name, applied, err)
		}
		if applied, err := other.ApplyCheckpointDelta(deltas[0]); !applied || err != nil {
			t.Errorf("%s: the true delta: %t, %v", name, applied, err)
		}
	}
}
