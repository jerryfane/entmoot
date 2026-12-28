package membership

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"math/big"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/keystore"
)

// fixture is a group plus the identities a test admits, removes and bans.
type fixture struct {
	t         *testing.T
	root      string
	groupID   entmoot.GroupID
	founder   *keystore.Identity
	group     *Group
	clockMS   int64
	nextNonce byte
}

func newFixture(t *testing.T, policy Policy) *fixture {
	t.Helper()
	founder := mustIdentity(t)
	f := &fixture{
		t:       t,
		root:    t.TempDir(),
		groupID: entmoot.GroupID{0x4d},
		founder: founder,
		clockMS: 1_000,
	}
	group, err := Create(f.root, founder, f.info(founder), f.groupID, policy, f.clockMS)
	if err != nil {
		t.Fatal(err)
	}
	group.SetNow(func() time.Time { return time.UnixMilli(f.clockMS) })
	t.Cleanup(func() { _ = group.Close() })
	f.group = group
	return f
}

func mustIdentity(t *testing.T) *keystore.Identity {
	t.Helper()
	identity, err := keystore.Generate()
	if err != nil {
		t.Fatal(err)
	}
	return identity
}

func (f *fixture) info(identity *keystore.Identity) entmoot.NodeInfo {
	f.t.Helper()
	info, err := identityInfo(identity)
	if err != nil {
		f.t.Fatal(err)
	}
	return info
}

func (f *fixture) memberID(identity *keystore.Identity) entmoot.MemberID {
	f.t.Helper()
	id, err := entmoot.MemberIDFromPublicKey(identity.PublicKey)
	if err != nil {
		f.t.Fatal(err)
	}
	return id
}

func (f *fixture) tick(ms int64) { f.clockMS += ms }

// invite mints a capability the way a founder or admin does.
func (f *fixture) invite(issuer *keystore.Identity, target *keystore.Identity, maxUses int) entmoot.BootstrapCapability {
	f.t.Helper()
	capability := entmoot.BootstrapCapability{
		GroupID:     f.groupID,
		Founder:     f.info(f.founder),
		MaxUses:     maxUses,
		IssuedAtMS:  f.clockMS - 1,
		ExpiresAtMS: f.clockMS + 3_600_000,
	}
	if issuer != f.founder {
		issuerInfo := f.info(issuer)
		capability.Issuer = &issuerInfo
	}
	if target != nil {
		info := f.info(target)
		capability.TargetPublicKey = info.EntmootPubKey
		capability.TargetMemberID = *info.MemberID
		capability.TargetPeerID = info.PeerID
	}
	f.nextNonce++
	capability.Nonce[0] = f.nextNonce
	if _, err := rand.Read(capability.Nonce[1:]); err != nil {
		f.t.Fatal(err)
	}
	if err := SignInvite(issuer, &capability); err != nil {
		f.t.Fatal(err)
	}
	return capability
}

// sign builds and signs a record without applying it, so a test can apply the
// same set in different orders.
func (f *fixture) sign(identity *keystore.Identity, rec Record) Record {
	f.t.Helper()
	rec.GroupID = f.groupID
	rec.Actor = f.info(identity)
	if rec.Kind == KindJoin || rec.Kind == KindLeave {
		rec.Subject = rec.Actor
	}
	if rec.Timestamp == 0 {
		f.tick(10)
		rec.Timestamp = f.clockMS
	}
	signed, err := SignRecord(identity, rec)
	if err != nil {
		f.t.Fatal(err)
	}
	return signed
}

// join admits an identity with a fresh founder-issued invite.
func (f *fixture) join(identity *keystore.Identity) Record {
	f.t.Helper()
	capability := f.invite(f.founder, identity, 1)
	rec := f.sign(identity, Record{Kind: KindJoin, Invite: &capability})
	if _, err := f.group.Apply(rec); err != nil {
		f.t.Fatal(err)
	}
	return rec
}

// joinWith admits an identity by redeeming a caller-supplied invite, so a test
// can drive one invite's use limit.
func (f *fixture) joinWith(identity *keystore.Identity, capability entmoot.BootstrapCapability) Record {
	f.t.Helper()
	rec := f.sign(identity, Record{Kind: KindJoin, Invite: &capability})
	if _, err := f.group.Apply(rec); err != nil {
		f.t.Fatal(err)
	}
	return rec
}

func (f *fixture) apply(rec Record) {
	f.t.Helper()
	if _, err := f.group.Apply(rec); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixture) grantAdmin(admins ...entmoot.MemberID) Record {
	f.t.Helper()
	policy := f.group.Policy()
	policy.Admins = SortAdmins(admins)
	rec, err := f.group.SignRecord(f.founder, Record{Kind: KindPolicy, Policy: &policy})
	if err != nil {
		f.t.Fatal(err)
	}
	return rec
}

func shuffle(t *testing.T, records []Record) []Record {
	t.Helper()
	out := append([]Record(nil), records...)
	for i := len(out) - 1; i > 0; i-- {
		n, err := rand.Int(rand.Reader, big.NewInt(int64(i+1)))
		if err != nil {
			t.Fatal(err)
		}
		j := int(n.Int64())
		out[i], out[j] = out[j], out[i]
	}
	return out
}

// The property the whole design rests on: two nodes that hold the same records
// agree on the membership, whatever order those records arrived in. Without
// it, concurrent writers fork the group the way the linear chain did.
func TestProjectionIsOrderIndependent(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	base := f.group.Canonical()

	var records []Record
	var joiners []*keystore.Identity
	for i := 0; i < 8; i++ {
		joiner := mustIdentity(t)
		joiners = append(joiners, joiner)
		capability := f.invite(f.founder, joiner, 1)
		records = append(records, f.sign(joiner, Record{Kind: KindJoin, Invite: &capability}))
	}
	// An admin, a removal, a ban, an unban, a leave, a rekey and a revoke, so
	// every record kind is in the mix.
	admin := joiners[0]
	policy := DefaultPolicy()
	policy.Admins = SortAdmins([]entmoot.MemberID{f.memberID(admin)})
	f.tick(10)
	records = append(records, f.sign(f.founder, Record{Kind: KindPolicy, Policy: &policy}))
	records = append(records, f.sign(admin, Record{Kind: KindRemove, Subject: f.info(joiners[1])}))
	records = append(records, f.sign(f.founder, Record{Kind: KindRemove, Subject: f.info(joiners[2]), Banned: true}))
	records = append(records, f.sign(f.founder, Record{Kind: KindRemove, Subject: f.info(joiners[3]), Banned: true}))
	f.tick(10)
	records = append(records, f.sign(f.founder, Record{Kind: KindUnban, Subject: f.info(joiners[3])}))
	records = append(records, f.sign(joiners[4], Record{Kind: KindLeave}))
	rekeyed := mustIdentity(t)
	records = append(records, f.sign(joiners[5], Record{Kind: KindRekey, Subject: f.info(rekeyed)}))
	revoked := f.invite(f.founder, nil, 4)
	records = append(records, f.sign(f.founder, Record{Kind: KindRevokeInvite, InviteNonce: revoked.Nonce}))
	stranger := mustIdentity(t)
	records = append(records, f.sign(stranger, Record{Kind: KindJoin, Invite: &revoked}))

	want, wantEffective := Project(base, records)
	for round := 0; round < 20; round++ {
		got, gotEffective := Project(base, shuffle(t, records))
		if len(gotEffective) != len(wantEffective) {
			t.Fatalf("round %d: %d effective records, want %d", round, len(gotEffective), len(wantEffective))
		}
		if !sameMembership(got, want) {
			t.Fatalf("round %d projected a different membership: %v vs %v", round, got.MemberIDs(), want.MemberIDs())
		}
	}

	// And the result is the one a reader would expect: the founder, the admin,
	// the two untouched joiners and the rekeyed identity. An unban clears the
	// bar to rejoining; it does not put the member back, so joiners[3] is out
	// until it redeems an invite again.
	if len(want.Members) != 5 {
		t.Fatalf("members = %d, want 5 (founder, admin, 2 untouched joiners, 1 rekeyed)", len(want.Members))
	}
	for _, absent := range []*keystore.Identity{joiners[1], joiners[2], joiners[3], joiners[4], joiners[5], stranger} {
		if _, member := want.Members[f.memberID(absent)]; member {
			t.Fatalf("identity %s should not be a member", f.memberID(absent))
		}
	}
	if _, member := want.Members[f.memberID(rekeyed)]; !member {
		t.Fatal("the rekeyed identity is not a member")
	}
	if _, banned := want.Banned[f.memberID(joiners[2])]; !banned {
		t.Fatal("a banned member is not banned")
	}
	if _, banned := want.Banned[f.memberID(joiners[3])]; banned {
		t.Fatal("an unbanned member is still banned")
	}
}

// An invite is the only thing that admits a stranger to a private group, so
// the rules around it decide who gets in.
func TestJoinNeedsAValidInviteUnlessOpen(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	stranger := mustIdentity(t)

	bare := f.sign(stranger, Record{Kind: KindJoin})
	f.apply(bare)
	if f.group.IsMemberID(f.memberID(stranger)) {
		t.Fatal("an invite-only group admitted a join with no invite")
	}

	// An invite signed by someone who is not the founder and not an admin.
	outsider := mustIdentity(t)
	forged := f.invite(outsider, stranger, 1)
	f.apply(f.sign(stranger, Record{Kind: KindJoin, Invite: &forged}))
	if f.group.IsMemberID(f.memberID(stranger)) {
		t.Fatal("a join with an unauthorised issuer was admitted")
	}

	// An invite bound to somebody else cannot even be signed into a join: the
	// binding is part of what a record has to be internally consistent about,
	// so it never reaches the group.
	other := mustIdentity(t)
	bound := f.invite(f.founder, other, 1)
	misused := Record{
		Kind: KindJoin, GroupID: f.groupID, Actor: f.info(stranger),
		Subject: f.info(stranger), Invite: &bound, Timestamp: f.clockMS + 1,
	}
	if _, err := SignRecord(stranger, misused); err == nil {
		t.Fatal("a join redeeming another identity's invite was signed")
	}

	// A previously delegated admin whose delegation was withdrawn.
	admin := mustIdentity(t)
	f.join(admin)
	f.grantAdmin(f.memberID(admin))
	adminInvite := f.invite(admin, stranger, 1)
	f.grantAdmin()
	f.apply(f.sign(stranger, Record{Kind: KindJoin, Invite: &adminInvite}))
	if f.group.IsMemberID(f.memberID(stranger)) {
		t.Fatal("a demoted admin's invite still admitted a member")
	}

	// The same bare join works once the group is open.
	policy := f.group.Policy()
	policy.JoinRule = JoinRuleOpen
	if _, err := f.group.SignRecord(f.founder, Record{Kind: KindPolicy, Policy: &policy}); err != nil {
		t.Fatal(err)
	}
	newcomer := mustIdentity(t)
	f.apply(f.sign(newcomer, Record{Kind: KindJoin}))
	if !f.group.IsMemberID(f.memberID(newcomer)) {
		t.Fatal("an open group refused a join with no invite")
	}
}

// A use limit has to hold without a coordinator counting redemptions, and it
// has to survive the records being folded into a checkpoint.
func TestInviteUsesAreCountedDeterministically(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	shared := f.invite(f.founder, nil, 2)

	var joins []Record
	var joiners []*keystore.Identity
	for i := 0; i < 3; i++ {
		joiner := mustIdentity(t)
		joiners = append(joiners, joiner)
		f.tick(10)
		joins = append(joins, f.sign(joiner, Record{Kind: KindJoin, Invite: &shared, Timestamp: f.clockMS}))
	}
	for _, join := range joins {
		f.apply(join)
	}

	admitted := 0
	for _, joiner := range joiners {
		if f.group.IsMemberID(f.memberID(joiner)) {
			admitted++
		}
	}
	if admitted != 2 {
		t.Fatalf("%d joiners admitted on a two-use invite, want 2", admitted)
	}
	// The two earliest win, so every node admits the same two.
	if !f.group.IsMemberID(f.memberID(joiners[0])) || !f.group.IsMemberID(f.memberID(joiners[1])) {
		t.Fatal("the admitted pair is not the two earliest joins")
	}

	// The count survives a checkpoint: a fourth attempt after the records are
	// folded away must still be refused.
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("checkpoint: signed=%t err=%v", signed, err)
	}
	if uses := f.group.Canonical().InviteUses; len(uses) != 1 || uses[0].Uses != 2 {
		t.Fatalf("checkpoint invite uses = %+v, want one nonce with 2 uses", uses)
	}
	late := mustIdentity(t)
	f.tick(10)
	f.apply(f.sign(late, Record{Kind: KindJoin, Invite: &shared, Timestamp: f.clockMS}))
	if f.group.IsMemberID(f.memberID(late)) {
		t.Fatal("an exhausted invite admitted another member after a checkpoint")
	}
}

// Removal must beat a concurrent join, and a member removed without a ban may
// come back with a later invite.
func TestRemoveWinsAndRejoinAfterRemoveNeedsLaterTimestamp(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	member := mustIdentity(t)
	f.join(member)

	f.tick(10)
	removal := f.sign(f.founder, Record{Kind: KindRemove, Subject: f.info(member)})
	// A join authored before the removal, arriving after it, must not undo it.
	stale := f.invite(f.founder, member, 1)
	earlier := f.sign(member, Record{Kind: KindJoin, Invite: &stale, Timestamp: removal.Timestamp - 5})
	f.apply(removal)
	f.apply(earlier)
	if f.group.IsMemberID(f.memberID(member)) {
		t.Fatal("a join from before the removal re-admitted a removed member")
	}

	// A join after it does re-admit: plain removal is not a ban.
	f.tick(10)
	fresh := f.invite(f.founder, member, 1)
	f.apply(f.sign(member, Record{Kind: KindJoin, Invite: &fresh, Timestamp: f.clockMS}))
	if !f.group.IsMemberID(f.memberID(member)) {
		t.Fatal("a removed member could not rejoin with a later invite")
	}
}

func TestBanBlocksJoinUntilUnban(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	member := mustIdentity(t)
	f.join(member)
	admin := mustIdentity(t)
	f.join(admin)
	f.grantAdmin(f.memberID(admin))

	if _, err := f.group.SignRecord(f.founder, Record{Kind: KindRemove, Subject: f.info(member), Banned: true}); err != nil {
		t.Fatal(err)
	}
	f.tick(10)
	again := f.invite(f.founder, member, 1)
	f.apply(f.sign(member, Record{Kind: KindJoin, Invite: &again, Timestamp: f.clockMS}))
	if f.group.IsMemberID(f.memberID(member)) {
		t.Fatal("a banned identity rejoined")
	}

	// An admin cannot lift a ban: that is the founder's decision.
	f.apply(f.sign(admin, Record{Kind: KindUnban, Subject: f.info(member)}))
	if !f.group.IsBanned(f.memberID(member)) {
		t.Fatal("an admin lifted a ban")
	}

	if _, err := f.group.SignRecord(f.founder, Record{Kind: KindUnban, Subject: f.info(member)}); err != nil {
		t.Fatal(err)
	}
	if f.group.IsBanned(f.memberID(member)) {
		t.Fatal("the founder's unban did not take effect")
	}
	f.tick(10)
	third := f.invite(f.founder, member, 1)
	f.apply(f.sign(member, Record{Kind: KindJoin, Invite: &third, Timestamp: f.clockMS}))
	if !f.group.IsMemberID(f.memberID(member)) {
		t.Fatal("an unbanned identity could not rejoin")
	}
}

func TestAdminCannotRemoveFounderOrAnotherAdmin(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	first := mustIdentity(t)
	second := mustIdentity(t)
	f.join(first)
	f.join(second)
	f.grantAdmin(f.memberID(first), f.memberID(second))

	f.apply(f.sign(first, Record{Kind: KindRemove, Subject: f.info(f.founder)}))
	if !f.group.IsMemberID(f.memberID(f.founder)) {
		t.Fatal("an admin removed the founder")
	}
	f.apply(f.sign(first, Record{Kind: KindRemove, Subject: f.info(second)}))
	if !f.group.IsMemberID(f.memberID(second)) {
		t.Fatal("an admin removed another admin")
	}
	// An admin may stand down.
	f.apply(f.sign(first, Record{Kind: KindRemove, Subject: f.info(first)}))
	if f.group.IsMemberID(f.memberID(first)) {
		t.Fatal("an admin could not remove itself")
	}
	// An ordinary member cannot remove anyone.
	ordinary := mustIdentity(t)
	f.join(ordinary)
	f.apply(f.sign(ordinary, Record{Kind: KindRemove, Subject: f.info(second)}))
	if !f.group.IsMemberID(f.memberID(second)) {
		t.Fatal("an ordinary member removed an admin")
	}
}

// Rotating a key is a member's own business, and a ban follows the person, not
// the key.
func TestRekeyMovesMembershipAndInheritsBan(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	member := mustIdentity(t)
	f.join(member)
	replacement := mustIdentity(t)

	f.apply(f.sign(member, Record{Kind: KindRekey, Subject: f.info(replacement)}))
	if f.group.IsMemberID(f.memberID(member)) {
		t.Fatal("the old identity is still a member after a rekey")
	}
	if !f.group.IsMemberID(f.memberID(replacement)) {
		t.Fatal("the new identity is not a member after a rekey")
	}

	// A banned member cannot escape the ban by rekeying.
	banned := mustIdentity(t)
	f.join(banned)
	if _, err := f.group.SignRecord(f.founder, Record{Kind: KindRemove, Subject: f.info(banned), Banned: true}); err != nil {
		t.Fatal(err)
	}
	escape := mustIdentity(t)
	f.tick(10)
	f.apply(f.sign(banned, Record{Kind: KindRekey, Subject: f.info(escape), Timestamp: f.clockMS}))
	if f.group.IsMemberID(f.memberID(escape)) {
		t.Fatal("a banned member rekeyed its way back in")
	}
}

// A checkpoint is what makes the records behind it disposable, so a record
// from before one must never be applied again: that is what would let a
// discarded change come back.
func TestStaleRecordCannotResurrectAMember(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	member := mustIdentity(t)
	f.join(member)
	rejoin := f.invite(f.founder, member, 1)
	f.tick(10)
	old := f.sign(member, Record{Kind: KindJoin, Invite: &rejoin, Timestamp: f.clockMS})

	if _, err := f.group.SignRecord(f.founder, Record{Kind: KindRemove, Subject: f.info(member)}); err != nil {
		t.Fatal(err)
	}
	f.tick(10)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("checkpoint: signed=%t err=%v", signed, err)
	}
	if f.group.IsMemberID(f.memberID(member)) {
		t.Fatal("the removed member survived the checkpoint")
	}

	_, err := f.group.Apply(old)
	if !errors.Is(err, ErrStale) {
		t.Fatalf("applying a pre-checkpoint join returned %v, want ErrStale", err)
	}
	if f.group.IsMemberID(f.memberID(member)) {
		t.Fatal("a stale join resurrected a removed member")
	}
}

func TestCheckpointRequiresAuthorisedSignerAndKnownPrevious(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	member := mustIdentity(t)
	f.join(member)

	// An ordinary member cannot sign a checkpoint.
	if _, _, err := f.group.SignCheckpoint(member, true); !errors.Is(err, ErrNotAuthorised) {
		t.Fatalf("an ordinary member signing a checkpoint returned %v, want ErrNotAuthorised", err)
	}

	// A checkpoint chaining onto one we do not hold cannot be checked yet.
	orphan := f.group.State().Checkpoint(f.groupID, 9, entmoot.RosterEntryID{0x99}, 0, f.clockMS+1)
	signedOrphan, err := SignCheckpoint(f.founder, f.info(f.founder), orphan)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.group.ApplyCheckpoint(signedOrphan); !errors.Is(err, ErrUnknownPrevious) {
		t.Fatalf("an orphan checkpoint returned %v, want ErrUnknownPrevious", err)
	}
}

// Two admins may checkpoint the same sequence. Every node must pick the same
// one without asking anybody.
func TestConcurrentCheckpointsSettleOnOneCanonical(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	first, second := mustIdentity(t), mustIdentity(t)
	f.join(first)
	f.join(second)
	f.grantAdmin(f.memberID(first), f.memberID(second))
	f.tick(10)
	// A checkpoint that names both admins: a signer is judged by the
	// checkpoint before it, so the grant has to be in the base before either
	// admin can sign.
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("base checkpoint: signed=%t err=%v", signed, err)
	}
	base := f.group.Canonical()
	state := f.group.State()

	f.tick(10)
	third := mustIdentity(t)
	f.join(third)
	state, _ = Project(base, f.group.Pending())
	early := state.Checkpoint(f.groupID, base.Sequence+1, base.ID, 1, f.clockMS)
	earlySigned, err := SignCheckpoint(first, f.info(first), early)
	if err != nil {
		t.Fatal(err)
	}
	late := state.Checkpoint(f.groupID, base.Sequence+1, base.ID, 1, f.clockMS+5)
	lateSigned, err := SignCheckpoint(second, f.info(second), late)
	if err != nil {
		t.Fatal(err)
	}

	// The later one wins its sequence - at one sequence the coverage bound may
	// not move backwards - and it wins whichever order the two arrive in, or
	// two nodes that received them in different orders would disagree.
	for _, order := range [][]Checkpoint{{lateSigned, earlySigned}, {earlySigned, lateSigned}} {
		group := mustAdoptedCopy(t, base, f.group.Pending())
		for _, cp := range order {
			if _, err := group.ApplyCheckpoint(cp); err != nil {
				t.Fatalf("apply %s: %v", cp.ID, err)
			}
		}
		if got := group.Canonical().ID; got != lateSigned.ID {
			t.Fatalf("canonical checkpoint is %s, want the later %s", got, lateSigned.ID)
		}
		if !group.IsMemberID(f.memberID(third)) {
			t.Fatal("settling lost the member the checkpoints folded in")
		}
		if err := group.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// mustAdoptedCopy is a second node holding the same base checkpoint and the
// same records, so a test can replay checkpoints in either arrival order.
func mustAdoptedCopy(t *testing.T, base Checkpoint, records []Record) *Group {
	t.Helper()
	group, err := Adopt(t.TempDir(), base)
	if err != nil {
		t.Fatal(err)
	}
	for _, rec := range records {
		if _, err := group.Apply(rec); err != nil {
			t.Fatalf("seed record: %v", err)
		}
	}
	return group
}

// A founder-signed checkpoint wins its sequence against an admin's at the same
// timestamp: it is the only kind a node holding no group state can adopt, so
// preferring it is what keeps a group joinable while admins keep checkpointing.
// It wins the tie only - the coverage bound decides first, because moving that
// backwards loses members.
func TestFounderSignedCheckpointWinsItsSequence(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	admin := mustIdentity(t)
	f.join(admin)
	f.grantAdmin(f.memberID(admin))
	f.tick(10)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("base checkpoint: signed=%t err=%v", signed, err)
	}
	base := f.group.Canonical()

	f.tick(10)
	f.join(mustIdentity(t))
	state, _ := Project(base, f.group.Pending())
	adminBody := state.Checkpoint(f.groupID, base.Sequence+1, base.ID, 1, f.clockMS)
	adminSigned, err := SignCheckpoint(admin, f.info(admin), adminBody)
	if err != nil {
		t.Fatal(err)
	}
	founderBody := state.Checkpoint(f.groupID, base.Sequence+1, base.ID, 1, f.clockMS)
	founderSignedCP, err := SignCheckpoint(f.founder, f.info(f.founder), founderBody)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.group.ApplyCheckpoint(adminSigned); err != nil {
		t.Fatal(err)
	}
	if _, err := f.group.ApplyCheckpoint(founderSignedCP); err != nil {
		t.Fatal(err)
	}
	if got := f.group.Canonical().ID; got != founderSignedCP.ID {
		t.Fatalf("canonical is %s, want the founder-signed %s", got, founderSignedCP.ID)
	}
	// And a node starting from nothing can adopt what this group now offers,
	// which is the whole reason for the preference.
	adopted, err := Adopt(t.TempDir(), f.group.Canonical())
	if err != nil {
		t.Fatalf("a joiner could not adopt the canonical checkpoint: %v", err)
	}
	defer adopted.Close()
}

// A member granted admin authority inside the window a checkpoint covers may
// not sign that checkpoint: a peer judges a checkpoint by its predecessor
// alone, so one signed on the strength of a grant the predecessor does not
// carry would be unverifiable — and would then make every later checkpoint
// unreachable for naming an unknown previous.
func TestFreshlyGrantedAdminWaitsOneCheckpoint(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	admin := mustIdentity(t)
	f.join(admin)
	f.grantAdmin(f.memberID(admin))
	f.tick(10)
	if _, _, err := f.group.SignCheckpoint(admin, true); !errors.Is(err, ErrNotAuthorised) {
		t.Fatalf("a freshly granted admin signed the checkpoint carrying its own grant: %v", err)
	}
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("founder checkpoint: signed=%t err=%v", signed, err)
	}
	// Now the base names it, so the next one is its to sign.
	f.tick(10)
	f.join(mustIdentity(t))
	f.tick(10)
	if _, signed, err := f.group.SignCheckpoint(admin, true); err != nil || !signed {
		t.Fatalf("the admin could not sign the following checkpoint: signed=%t err=%v", signed, err)
	}
}

func TestRetentionKeepsOneCheckpointLag(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	admin := mustIdentity(t)
	f.join(admin)
	f.grantAdmin(f.memberID(admin))
	f.tick(10)
	// A checkpoint that carries the grant: a signer is judged by the
	// checkpoint before it, so the admin can only sign once one names it.
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("grant checkpoint: signed=%t err=%v", signed, err)
	}
	first := mustIdentity(t)
	firstJoin := f.join(first)
	f.tick(10)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("first checkpoint: signed=%t err=%v", signed, err)
	}

	// The same body, signed by the other admin: checking it requires the
	// records behind the head, which a node that dropped them could not do.
	held := f.group.Canonical()
	competing := held
	competing.ID = entmoot.RosterEntryID{}
	competing.Signer = entmoot.NodeInfo{}
	competing.Signature = nil
	signedCompeting, err := SignCheckpoint(admin, f.info(admin), competing)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.group.ApplyCheckpoint(signedCompeting); err != nil {
		t.Fatalf("a checkpoint at the held sequence was refused: %v", err)
	}
	if !f.group.IsMemberID(f.memberID(first)) {
		t.Fatal("settling two checkpoints at one sequence lost a member")
	}

	second := mustIdentity(t)
	f.join(second)
	f.tick(10)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("second checkpoint: signed=%t err=%v", signed, err)
	}
	if !f.group.IsMemberID(f.memberID(first)) || !f.group.IsMemberID(f.memberID(second)) {
		t.Fatal("retiring records lost a member")
	}
	if got := f.group.Canonical().Sequence; got != 3 {
		t.Fatalf("canonical sequence = %d, want 3", got)
	}
	// A member admitted after the newest checkpoint: its record is still live,
	// so the served set is not empty and the assertions below are about what a
	// receiver is actually handed.
	third := mustIdentity(t)
	thirdJoin := f.join(third)

	// What a consumer sees of retirement: a record the canonical checkpoint has
	// folded in is inside it, so re-offering one is never taken as new and
	// changes no membership; and a fresh peer handed exactly what this node
	// serves reaches the same members — including the one admitted since the
	// checkpoint — and can still admit the next one.
	before := f.group.MemberIDs()
	reapplied, err := f.group.Apply(firstJoin)
	if err != nil && !errors.Is(err, ErrStale) {
		t.Fatalf("re-applying a record the checkpoint covers: %v", err)
	}
	if reapplied {
		t.Fatal("a record the canonical checkpoint already covers was accepted as new")
	}
	if got := f.group.MemberIDs(); !slices.Equal(got, before) {
		t.Fatalf("replaying a covered record changed the members to %v from %v", got, before)
	}

	// The folded record is also not handed to anyone else, while the record the
	// checkpoint does not cover still is: the served set is what a peer
	// receives, and a record already inside the canonical checkpoint is one the
	// receiver would have to refuse.
	offered := f.group.Pending()
	if !slices.ContainsFunc(offered, func(rec Record) bool { return rec.ID == thirdJoin.ID }) {
		t.Fatalf("the join that no checkpoint covers is not offered to peers: served %d records", len(offered))
	}
	for _, rec := range offered {
		if rec.ID == firstJoin.ID {
			t.Fatalf("the canonical checkpoint at sequence %d covers the %s record at %d, but it is still offered to peers",
				f.group.Canonical().Sequence, firstJoin.Kind, firstJoin.Timestamp)
		}
	}

	fresh := adoptServedSet(t, f.group)
	if got := fresh.MemberIDs(); !slices.Equal(got, f.group.MemberIDs()) {
		t.Fatalf("a peer given the served set holds %v, this node holds %v", got, f.group.MemberIDs())
	}
	newcomer := mustIdentity(t)
	welcome := f.invite(f.founder, newcomer, 1)
	if _, err := fresh.Apply(f.sign(newcomer, Record{Kind: KindJoin, Invite: &welcome})); err != nil {
		t.Fatalf("the fresh peer refused a join against its adopted checkpoint: %v", err)
	}
	if !fresh.IsMemberID(f.memberID(newcomer)) {
		t.Fatal("the fresh peer did not admit a newcomer joining under the checkpoint it adopted")
	}
}

// adoptServedSet builds the group a fresh peer ends up with when it is handed
// what a member serves: the retained checkpoints and the pending records. The
// peer starts from the canonical head, which is the only thing a node with no
// group state can check, and then takes what it can of the rest — an
// admin-signed checkpoint is believable only to a node that holds the records
// granting that admin, so a receiver skips those instead of trusting them.
// What must hold is that this is enough to reach the same members, and that
// every record the source serves is one the receiver can apply: a record the
// canonical checkpoint has already folded in would be refused here.
func adoptServedSet(t *testing.T, source *Group) *Group {
	t.Helper()
	served := source.CheckpointsSince(0)
	if len(served) == 0 {
		t.Fatal("the source group served no checkpoints, so a fresh peer could not start")
	}
	head := source.Canonical()
	fresh, err := Adopt(t.TempDir(), head)
	if err != nil {
		t.Fatalf("adopting the served head at sequence %d: %v", head.Sequence, err)
	}
	t.Cleanup(func() { _ = fresh.Close() })
	for _, checkpoint := range served {
		if checkpoint.ID == head.ID {
			continue
		}
		if _, err := fresh.ApplyCheckpoint(checkpoint); err != nil && !errors.Is(err, ErrNotAuthorised) && !errors.Is(err, ErrUnknownPrevious) {
			t.Fatalf("a peer given served checkpoint %d failed for an unexpected reason: %v", checkpoint.Sequence, err)
		}
	}
	if got := fresh.Canonical().ID; got != head.ID {
		t.Fatalf("a peer given the served set settled on checkpoint %s, the source holds %s", got, head.ID)
	}
	for _, record := range source.Pending() {
		if _, err := fresh.Apply(record); err != nil {
			t.Fatalf("a peer given the served set refused the %s record at %d: %v", record.Kind, record.Timestamp, err)
		}
	}
	return fresh
}

// A newly created moot has no long-lived database reader yet. Concurrent ESP
// discovery must not mistake SQLite connection contention for a missing moot.
func TestConcurrentOpenKeepsCommittedMembershipVisible(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	wantHead := f.group.Canonical().ID
	wantMembers := f.group.MemberIDs()
	if err := f.group.Close(); err != nil {
		t.Fatal(err)
	}
	for range 100 {
		var readers sync.WaitGroup
		start := make(chan struct{})
		for range 2 {
			readers.Go(func() {
				<-start
				group, err := Open(f.root, f.groupID)
				if err != nil {
					t.Errorf("committed moot became unavailable: %v", err)
					return
				}
				if group.Canonical().ID != wantHead || !slices.Equal(group.MemberIDs(), wantMembers) {
					t.Error("concurrent discovery changed committed membership")
				}
				if err := group.Close(); err != nil {
					t.Error(err)
				}
			})
		}
		close(start)
		readers.Wait()
	}
}

func TestOpenReloadsExactState(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	member := mustIdentity(t)
	f.join(member)
	admin := mustIdentity(t)
	f.join(admin)
	f.grantAdmin(f.memberID(admin))
	f.tick(10)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("checkpoint: signed=%t err=%v", signed, err)
	}
	pending := mustIdentity(t)
	f.join(pending)

	wantCanonical := f.group.Canonical()
	wantMembers := f.group.MemberIDs()
	wantPending := len(f.group.Pending())
	if err := f.group.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(f.root, f.groupID)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got := reopened.Canonical().ID; got != wantCanonical.ID {
		t.Fatalf("reopened canonical %s, want %s", got, wantCanonical.ID)
	}
	if got := len(reopened.Pending()); got != wantPending {
		t.Fatalf("reopened pending = %d, want %d", got, wantPending)
	}
	if got := reopened.MemberIDs(); len(got) != len(wantMembers) {
		t.Fatalf("reopened members = %d, want %d", len(got), len(wantMembers))
	}
	if !reopened.CanAdminister(f.memberID(admin)) {
		t.Fatal("the reopened group lost its delegated admin")
	}
	if !reopened.IsMemberID(f.memberID(pending)) {
		t.Fatal("the reopened group lost a member admitted after the checkpoint")
	}
}

// A join that cannot take effect must say why, so a joiner is told rather than
// left guessing. The sentences are user-facing prose and may be reworded; what
// has to hold is that the join really is refused, that the group state carries
// the cause, that each cause earns its own non-empty explanation, and that a
// join which does take effect is explained as nothing at all.
func TestExplainJoinNamesTheReason(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	reasons := make(map[string]string, 4)

	// refused records the reason the group gives for a join, having proved the
	// join does not take effect.
	refused := func(cause string, rec Record) {
		t.Helper()
		subject, err := rec.SubjectMemberID()
		if err != nil {
			t.Fatalf("%s: join record names no usable subject: %v", cause, err)
		}
		reason := ExplainJoin(f.group.State(), rec)
		if reason == "" {
			t.Fatalf("%s: the group gave no reason for a join it refuses", cause)
		}
		if _, err := f.group.Apply(rec); err != nil {
			t.Fatalf("%s: apply: %v", cause, err)
		}
		if f.group.IsMemberID(subject) {
			t.Fatalf("%s: the join took effect anyway (reason %q)", cause, reason)
		}
		reasons[cause] = reason
	}

	stranger := mustIdentity(t)
	bare := f.sign(stranger, Record{Kind: KindJoin})
	if rule := f.group.Policy().JoinRule; rule != JoinRuleInvite || bare.Invite != nil {
		t.Fatalf("fixture: want an invite-only group and an inviteless join, got rule %q invite=%t", rule, bare.Invite != nil)
	}
	refused("no invite", bare)

	capability := f.invite(f.founder, stranger, 1)
	if _, err := f.group.SignRecord(f.founder, Record{Kind: KindRevokeInvite, InviteNonce: capability.Nonce}); err != nil {
		t.Fatal(err)
	}
	f.tick(10)
	revoked := f.sign(stranger, Record{Kind: KindJoin, Invite: &capability, Timestamp: f.clockMS})
	if _, gone := f.group.State().RevokedInvites[capability.Nonce]; !gone {
		t.Fatal("fixture: the invite is not revoked in the group state")
	}
	refused("revoked invite", revoked)

	shared := f.invite(f.founder, nil, 1)
	firstUser := mustIdentity(t)
	if _, err := f.group.Apply(f.sign(firstUser, Record{Kind: KindJoin, Invite: &shared})); err != nil {
		t.Fatal(err)
	}
	if !f.group.IsMemberID(f.memberID(firstUser)) {
		t.Fatal("fixture: the single-use invite admitted nobody")
	}
	latecomer := mustIdentity(t)
	late := f.sign(latecomer, Record{Kind: KindJoin, Invite: &shared})
	if used := f.group.State().InviteUses[shared.Nonce]; used < shared.Uses() {
		t.Fatalf("fixture: the invite has %d of %d uses spent", used, shared.Uses())
	}
	refused("invite exhausted", late)

	banned := mustIdentity(t)
	f.join(banned)
	if _, err := f.group.SignRecord(f.founder, Record{Kind: KindRemove, Subject: f.info(banned), Banned: true}); err != nil {
		t.Fatal(err)
	}
	f.tick(10)
	again := f.invite(f.founder, banned, 1)
	attempt := f.sign(banned, Record{Kind: KindJoin, Invite: &again, Timestamp: f.clockMS})
	if !f.group.IsBanned(f.memberID(banned)) {
		t.Fatal("fixture: the identity is not banned in the group state")
	}
	refused("banned", attempt)

	// A join that does take effect leaves nothing to explain, so a caller can
	// read the empty reason as "no problem".
	admitted := f.join(mustIdentity(t))
	if reason := ExplainJoin(f.group.State(), admitted); reason != "" {
		t.Fatalf("an effective join was explained as %q", reason)
	}

	// Each cause earns its own sentence: one reason serving two different
	// problems tells a caller nothing it can act on.
	byReason := make(map[string]string, len(reasons))
	for cause, reason := range reasons {
		if other, clash := byReason[reason]; clash {
			t.Fatalf("%q and %q are both explained as %q", cause, other, reason)
		}
		byReason[reason] = cause
	}
}

// Project itself must ignore a record the base checkpoint already accounts
// for, not only the store that calls it: verifying a peer's checkpoint means
// projecting our own records onto it, and a replayed older record leaking into
// that calculation would quietly undo a change the group has moved past.
func TestProjectIgnoresRecordsTheCheckpointAlreadyCovers(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	member := mustIdentity(t)
	f.join(member)
	f.tick(10)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("checkpoint: signed=%t err=%v", signed, err)
	}
	base := f.group.Canonical()
	if !f.group.IsMemberID(f.memberID(member)) {
		t.Fatal("fixture: the member should be in the checkpoint")
	}

	// A founder-signed removal from before the checkpoint. It is perfectly
	// valid in isolation, which is the point: only its age disqualifies it.
	replayed, err := SignRecord(f.founder, Record{
		Kind: KindRemove, GroupID: f.groupID, Actor: f.info(f.founder),
		Subject: f.info(member), Timestamp: base.Timestamp - 1,
	})
	if err != nil {
		t.Fatal(err)
	}

	state, effective := Project(base, []Record{replayed})
	if len(effective) != 0 {
		t.Fatalf("a record older than the checkpoint was effective: %+v", effective)
	}
	if _, stillMember := state.Members[f.memberID(member)]; !stillMember {
		t.Fatal("a replayed record from before the checkpoint removed a current member")
	}

	// The store refuses it for the same reason, so it cannot be persisted and
	// then applied on the next reload.
	if _, err := f.group.Apply(replayed); !errors.Is(err, ErrStale) {
		t.Fatalf("applying it returned %v, want ErrStale", err)
	}
}

// ApplyCheckpoint must judge the signer itself, not rely on the signing path:
// checkpoints arrive from peers, and one signed by someone with no authority
// would otherwise replace this node's view of the membership.
func TestApplyCheckpointRefusesAnUnauthorisedSigner(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	member := mustIdentity(t)
	f.join(member)
	base := f.group.Canonical()

	f.tick(10)
	body := f.group.State().Checkpoint(f.groupID, base.Sequence+1, base.ID, 1, f.clockMS)
	forged, err := SignCheckpoint(member, f.info(member), body)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.group.ApplyCheckpoint(forged); !errors.Is(err, ErrNotAuthorised) {
		t.Fatalf("a checkpoint signed by an ordinary member returned %v, want ErrNotAuthorised", err)
	}
	if got := f.group.Canonical().ID; got != base.ID {
		t.Fatalf("a refused checkpoint became canonical: %s", got)
	}

	// An outsider's checkpoint is refused too, even though it is well formed.
	outsider := mustIdentity(t)
	outsiderBody := f.group.State().Checkpoint(f.groupID, base.Sequence+1, base.ID, 1, f.clockMS+1)
	outsiderSigned, err := SignCheckpoint(outsider, f.info(outsider), outsiderBody)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.group.ApplyCheckpoint(outsiderSigned); !errors.Is(err, ErrNotAuthorised) {
		t.Fatalf("an outsider's checkpoint returned %v, want ErrNotAuthorised", err)
	}
}

// Records made in the same millisecond still need one settled outcome, and
// which one it is matters: admitting somebody by mistake is recoverable,
// failing to remove them is not, and a member who leaves must stay gone.
func TestRecordsInTheSameInstantResolveSafely(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	base := f.group.Canonical()

	// A join and a removal of that joiner, at the same instant: out.
	joiner := mustIdentity(t)
	capability := f.invite(f.founder, joiner, 1)
	at := f.clockMS + 50
	join := f.sign(joiner, Record{Kind: KindJoin, Invite: &capability, Timestamp: at})
	removal := f.sign(f.founder, Record{Kind: KindRemove, Subject: f.info(joiner), Timestamp: at})
	state, _ := Project(base, []Record{removal, join})
	if _, member := state.Members[f.memberID(joiner)]; member {
		t.Fatal("a removal lost to a join made in the same instant")
	}

	// A join and the joiner's own leave, at the same instant: out.
	quitter := mustIdentity(t)
	quitInvite := f.invite(f.founder, quitter, 1)
	quitJoin := f.sign(quitter, Record{Kind: KindJoin, Invite: &quitInvite, Timestamp: at})
	leave := f.sign(quitter, Record{Kind: KindLeave, Timestamp: at})
	state, _ = Project(base, []Record{leave, quitJoin})
	if _, member := state.Members[f.memberID(quitter)]; member {
		t.Fatal("a leave lost to a join made in the same instant")
	}

	// And a plain join in that instant still works, so the ordering is not
	// simply refusing everything.
	plain := mustIdentity(t)
	plainInvite := f.invite(f.founder, plain, 1)
	plainJoin := f.sign(plain, Record{Kind: KindJoin, Invite: &plainInvite, Timestamp: at})
	state, _ = Project(base, []Record{plainJoin})
	if _, member := state.Members[f.memberID(plain)]; !member {
		t.Fatal("an uncontested join in the same instant was refused")
	}
}

// A group that keeps checkpointing must keep converging. The node used to
// anchor its forward walk on the sequence-zero checkpoint, which retention
// then deleted: from that moment the canonical checkpoint could never advance
// and no record was ever retired again.
func TestCheckpointingPastTheRetentionWindowKeepsConverging(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	for round := 0; round < 6; round++ {
		f.join(mustIdentity(t))
		f.tick(10)
		checkpoint, signed, err := f.group.SignCheckpoint(f.founder, true)
		if err != nil || !signed {
			t.Fatalf("round %d: signed=%t err=%v", round, signed, err)
		}
		if got := f.group.Canonical().ID; got != checkpoint.ID {
			t.Fatalf("round %d: canonical is %s, want the checkpoint just signed %s", round, got, checkpoint.ID)
		}
		if got, want := f.group.Canonical().Sequence, uint64(round+1); got != want {
			t.Fatalf("round %d: canonical sequence = %d, want %d", round, got, want)
		}
	}
	// Seven members: the founder plus one per round. Retiring records must not
	// lose any of them.
	if got := len(f.group.MemberIDs()); got != 7 {
		t.Fatalf("membership = %d members, want 7", got)
	}
	// And the records behind the second-newest checkpoint are gone, which is
	// the storage claim the whole design rests on.
	canonical := f.group.Canonical()
	for _, rec := range f.group.Pending() {
		if rec.Timestamp <= canonical.Timestamp {
			t.Fatalf("checkpoint %d covers %s at %d, but it was never retired",
				canonical.Sequence, rec.Kind, rec.Timestamp)
		}
	}
}

// A checkpoint's own claim about who may sign it is worth nothing: its signer
// writes that claim. A node with no record in the covered window used to
// believe it, which let any peer install itself as an admin.
func TestCheckpointSignerCannotAuthoriseItself(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	member := mustIdentity(t)
	f.join(member)
	f.tick(10)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("base checkpoint: signed=%t err=%v", signed, err)
	}
	base := f.group.Canonical()

	// A quiet node: it holds the checkpoint but none of the records behind the
	// next one, so its only defence is refusing to read authority from the
	// claim itself.
	quietRoot := t.TempDir()
	quiet, err := Adopt(quietRoot, base)
	if err != nil {
		t.Fatal(err)
	}
	defer quiet.Close()

	stranger := mustIdentity(t)
	strangerID := f.memberID(stranger)
	forged := base
	forged.ID = entmoot.RosterEntryID{}
	forged.Sequence = base.Sequence + 1
	forged.Previous = base.ID
	forged.Timestamp = base.Timestamp + 1
	forged.Covered = 1
	forged.Members = append(append([]entmoot.NodeInfo(nil), base.Members...), f.info(stranger))
	sortCheckpointMembers(&forged)
	forged.Policy = base.Policy.Clone()
	forged.Policy.Admins = SortAdmins(append(append([]entmoot.MemberID(nil), base.Policy.Admins...), strangerID))
	forged.Signature = nil
	signedForgery, err := SignCheckpoint(stranger, f.info(stranger), forged)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := quiet.ApplyCheckpoint(signedForgery); !errors.Is(err, ErrNotAuthorised) {
		t.Fatalf("a stranger's self-authorised checkpoint was accepted: err=%v, admins now %v",
			err, quiet.Admins())
	}
	if quiet.CanAdminister(strangerID) {
		t.Fatal("the stranger became an admin")
	}
	if quiet.IsMemberID(strangerID) {
		t.Fatal("the stranger became a member")
	}
}

// The rule the one above does not reach: an ordinary member is a member of
// the previous checkpoint and its key matches the group's record for it, so
// every check after the authority check passes. Only CanAdminister stands
// between a plain member and rewriting membership for every quiet node, and
// removing it left the whole suite green.
func TestAnOrdinaryMemberMayNotSignACheckpoint(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	member := mustIdentity(t)
	memberID := f.memberID(member)
	f.join(member)
	f.tick(10)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("base checkpoint: signed=%t err=%v", signed, err)
	}
	base := f.group.Canonical()
	if base.Policy.HasAdmin(memberID) {
		t.Fatal("the fixture made the member an admin, so this proves nothing")
	}

	// The member signs its own checkpoint and evicts everybody else. It does
	// not claim admin rights, so nothing about the body looks forged.
	evicting := base
	evicting.ID = entmoot.RosterEntryID{}
	evicting.Sequence = base.Sequence + 1
	evicting.Previous = base.ID
	evicting.Timestamp = base.Timestamp + 1
	evicting.Covered = 1
	evicting.Members = []entmoot.NodeInfo{f.info(f.founder), f.info(member)}
	sortCheckpointMembers(&evicting)
	evicting.Policy = base.Policy.Clone()
	evicting.Signature = nil
	signedByMember, err := SignCheckpoint(member, f.info(member), evicting)
	if err != nil {
		t.Fatal(err)
	}

	// A quiet node holds the base checkpoint and none of the records behind
	// the next one, so the authority rule is all it has.
	quiet, err := Adopt(t.TempDir(), base)
	if err != nil {
		t.Fatal(err)
	}
	defer quiet.Close()
	if _, err := quiet.ApplyCheckpoint(signedByMember); !errors.Is(err, ErrNotAuthorised) {
		t.Fatalf("a non-admin member's checkpoint was accepted: %v", err)
	}
	if got := quiet.Canonical().Sequence; got != base.Sequence {
		t.Fatalf("the quiet node advanced to sequence %d", got)
	}
	// The group that holds the records refuses it too: authority does not
	// depend on what a node happens to have.
	if _, err := f.group.ApplyCheckpoint(signedByMember); !errors.Is(err, ErrNotAuthorised) {
		t.Fatalf("the founder's own node accepted it: %v", err)
	}
}

// sortCheckpointMembers puts a hand-built member list in the order a real
// checkpoint carries, so the signature covers a well-formed body.
func sortCheckpointMembers(cp *Checkpoint) {
	sort.Slice(cp.Members, func(i, j int) bool {
		left, _ := entmoot.ResolvedMemberID(cp.Members[i])
		right, _ := entmoot.ResolvedMemberID(cp.Members[j])
		return bytes.Compare(left[:], right[:]) < 0
	})
}

// A record dated exactly at the checkpoint's timestamp is inside it. The
// projection used a strict comparison while the store used an inclusive one,
// so such a record survived retention and was replayed on top of a checkpoint
// that had already folded it in. Invite-use counting is the one effect that is
// not idempotent, so the replay inflated it and split membership.
func TestRecordsAtTheCheckpointTimestampAreNotReplayed(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	first, second := mustIdentity(t), mustIdentity(t)
	invite := f.invite(f.founder, nil, 2)
	f.joinWith(first, invite)
	checkpoint, signed, err := f.group.SignCheckpoint(f.founder, true)
	if err != nil || !signed {
		t.Fatalf("checkpoint: signed=%t err=%v", signed, err)
	}
	joinRecord := f.group.Pending()
	if len(joinRecord) != 0 {
		t.Fatalf("checkpoint left %d records uncovered, want the join folded in", len(joinRecord))
	}
	if got := f.group.InviteUses(invite.Nonce); got != 1 {
		t.Fatalf("invite uses = %d, want 1", got)
	}

	// Retire it for real: a second checkpoint drops the records behind the
	// first, which is the state a peer one checkpoint behind re-delivers into.
	f.tick(10)
	f.join(mustIdentity(t))
	f.tick(10)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("second checkpoint: signed=%t err=%v", signed, err)
	}
	replay, err := SignRecord(first, Record{
		Version: Version, GroupID: f.groupID, Kind: KindJoin,
		Actor: f.info(first), Subject: f.info(first), Invite: &invite,
		Timestamp: checkpoint.Timestamp,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.group.Apply(replay); !errors.Is(err, ErrStale) {
		t.Fatalf("a record at the checkpoint timestamp was accepted: %v", err)
	}
	if got := f.group.InviteUses(invite.Nonce); got != 1 {
		t.Fatalf("the replay inflated invite uses to %d", got)
	}
	// The invite's second use is still available to somebody who has not used
	// it, which is what an inflated count would have denied.
	f.joinWith(second, invite)
	if !f.group.IsMemberID(f.memberID(second)) {
		t.Fatal("the invite's remaining use was denied")
	}
}

// The sibling case of the one above, on the other half of the same rule. A
// checkpoint that folds nothing in - what `roster checkpoint` mints on a quiet
// group - still succeeds one that did, and retirement drops the records behind
// its predecessor. The projection treated a zero fold count as covering
// nothing at all, so a node that still held those records replayed them while
// a node that had retired them did not: the same checkpoint, two invite-use
// counts, and an invite exhausted for one of them.
func TestCheckpointThatFoldsNothingStillCoversWhatItSucceeds(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	invite := f.invite(f.founder, nil, 2)
	first := mustIdentity(t)
	joined := f.joinWith(first, invite)
	left := f.sign(first, Record{Kind: KindLeave})
	f.apply(left)

	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("first checkpoint: signed=%t err=%v", signed, err)
	}
	f.tick(1_000)
	quiet, signed, err := f.group.SignCheckpoint(f.founder, true)
	if err != nil || !signed {
		t.Fatalf("second checkpoint: signed=%t err=%v", signed, err)
	}
	if quiet.Covered != 0 {
		t.Fatalf("second checkpoint folded %d records in, want the quiet case", quiet.Covered)
	}

	// One node retired the two records when the quiet checkpoint landed; a
	// peer a checkpoint behind still holds them and re-delivers them.
	held := []Record{joined, left}
	retired, _ := Project(quiet, nil)
	holding, effective := Project(quiet, held)
	if len(effective) != 0 {
		t.Fatalf("the quiet checkpoint left %d of its predecessor's records effective", len(effective))
	}
	if retired.InviteUses[invite.Nonce] != holding.InviteUses[invite.Nonce] {
		t.Fatalf("invite counted %d times after retirement and %d times while the records are held",
			retired.InviteUses[invite.Nonce], holding.InviteUses[invite.Nonce])
	}
	if _, back := holding.Members[f.memberID(first)]; back {
		t.Fatal("replaying the retired records re-admitted a member who had left")
	}

	// The store refuses what the projection skips, which is the invariant the
	// two halves of the rule exist to keep.
	for _, rec := range held {
		if _, err := f.group.Apply(rec); !errors.Is(err, ErrStale) {
			t.Fatalf("the store accepted a record the projection skips: %v", err)
		}
	}

	// The invite's second use still belongs to somebody who has not used it.
	second := mustIdentity(t)
	f.tick(10)
	if _, err := f.group.Apply(f.sign(second, Record{Kind: KindJoin, Invite: &invite})); err != nil {
		t.Fatalf("the invite's second use was denied: %v", err)
	}
}

// The other side of the fold-count clause: checkpoint 0 carries its own
// signing time, not a record's, so it covers nothing at that instant. A first
// join minted in the same millisecond the group was created has to land, or a
// group cannot be used until its creation millisecond has passed.
func TestGenesisDoesNotCoverItsOwnMillisecond(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	genesis := f.group.Canonical()
	if genesis.Covered != 0 {
		t.Fatalf("genesis folded %d records in", genesis.Covered)
	}
	joiner := mustIdentity(t)
	invite := f.invite(f.founder, joiner, 1)
	rec := f.sign(joiner, Record{Kind: KindJoin, Invite: &invite, Timestamp: genesis.Timestamp})
	if _, err := f.group.Apply(rec); err != nil {
		t.Fatalf("a join minted in the group's creation millisecond was refused: %v", err)
	}
	if !f.group.IsMemberID(f.memberID(joiner)) {
		t.Fatal("the joiner is not a member")
	}
}

// A checkpoint dated far in the future would make every legitimate record
// stale and freeze the node until that date arrived, so it is refused.
func TestCheckpointFarAheadOfTheLocalClockIsRefused(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	f.join(mustIdentity(t))
	f.tick(10)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("base checkpoint: signed=%t err=%v", signed, err)
	}
	base := f.group.Canonical()
	future := base
	future.ID = entmoot.RosterEntryID{}
	future.Sequence = base.Sequence + 1
	future.Previous = base.ID
	future.Timestamp = f.clockMS + (24 * time.Hour).Milliseconds()
	future.Covered = 0
	future.Signature = nil
	signedFuture, err := SignCheckpoint(f.founder, f.info(f.founder), future)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.group.ApplyCheckpoint(signedFuture); err == nil {
		t.Fatal("a checkpoint dated a day ahead was accepted")
	}
	if got := f.group.Canonical().ID; got != base.ID {
		t.Fatalf("canonical moved to %s", got)
	}
	// And the group still accepts ordinary records, which a future-dated
	// checkpoint would have made stale.
	late := mustIdentity(t)
	f.tick(10)
	f.join(late)
	if !f.group.IsMemberID(f.memberID(late)) {
		t.Fatal("a legitimate join was refused after the future-dated checkpoint")
	}
}

// The same asymmetry from the other side. Retirement drops records through
// the PREVIOUS checkpoint's timestamp while coverage bounds at the canonical
// one, so a successor dated behind its predecessor would retire records it
// does not cover, and a peer one checkpoint behind would replay them.
// SignCheckpoint always advances the timestamp; nothing checked it on a
// checkpoint arriving from a peer.
func TestABackdatedCheckpointIsRefused(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	f.join(mustIdentity(t))
	f.tick(10)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("base checkpoint: signed=%t err=%v", signed, err)
	}
	base := f.group.Canonical()

	backdated := base
	backdated.ID = entmoot.RosterEntryID{}
	backdated.Sequence = base.Sequence + 1
	backdated.Previous = base.ID
	backdated.Timestamp = base.Timestamp - 1
	backdated.Covered = 0
	backdated.Signature = nil
	signedBackdate, err := SignCheckpoint(f.founder, f.info(f.founder), backdated)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.group.ApplyCheckpoint(signedBackdate); !errors.Is(err, entmoot.ErrRosterReject) {
		t.Fatalf("a checkpoint dated before its predecessor was accepted: %v", err)
	}
	if got := f.group.Canonical().ID; got != base.ID {
		t.Fatalf("canonical moved to a backdated checkpoint (%s)", got)
	}

	// A checkpoint at exactly the predecessor's timestamp is refused too: it
	// would advance the sequence while covering nothing new.
	level := backdated
	level.Timestamp = base.Timestamp
	level.ID = entmoot.RosterEntryID{}
	level.Signature = nil
	signedLevel, err := SignCheckpoint(f.founder, f.info(f.founder), level)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.group.ApplyCheckpoint(signedLevel); !errors.Is(err, entmoot.ErrRosterReject) {
		t.Fatalf("a checkpoint at its predecessor's timestamp was accepted: %v", err)
	}

	// The founder's own cadence still lands, so the rule does not stall the
	// group it protects.
	f.tick(10)
	f.join(mustIdentity(t))
	f.tick(10)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("the next legitimate checkpoint was refused: signed=%t err=%v", signed, err)
	}
	if got := f.group.Canonical().Sequence; got != base.Sequence+1 {
		t.Fatalf("canonical sequence = %d, want %d", got, base.Sequence+1)
	}
}

// LegacyHead is signed into checkpoint 0 to bind an upgrade to the chain it
// replaces. A checkpoint naming a chain this node does not hold, or naming a
// different head, is refused rather than believed.
func TestCheckpointMustNameTheRosterChainItReplaces(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	base := f.group.Canonical()
	other := entmoot.RosterEntryID{0x7f}
	claiming := base
	claiming.ID = entmoot.RosterEntryID{}
	claiming.LegacyHead = &other
	claiming.Signature = nil
	signedClaim, err := SignCheckpoint(f.founder, f.info(f.founder), claiming)
	if err != nil {
		t.Fatal(err)
	}
	// A fresh node adopting it: there is no chain here, so the claim is a
	// fabrication and must be refused rather than installed.
	root := t.TempDir()
	group, err := Adopt(root, signedClaim)
	if err == nil {
		_ = group.Close()
		t.Fatal("a root checkpoint claiming an upgrade with no chain behind it was adopted")
	}
	if !errors.Is(err, entmoot.ErrRosterReject) {
		t.Fatalf("refusal was %v, want a roster rejection", err)
	}
	// Refused means not installed: no store is left behind to be opened on
	// the refused checkpoint, and the genuine one can still be adopted.
	if Exists(root, f.groupID) {
		t.Fatal("a refused adoption left a membership store behind")
	}
	genuine, err := Adopt(root, base)
	if err != nil {
		t.Fatalf("adopting the genuine checkpoint after a refused one: %v", err)
	}
	if got := genuine.Canonical().ID; got != base.ID {
		t.Fatalf("canonical checkpoint is %s, want %s", got, base.ID)
	}
	_ = genuine.Close()
}

// A node holding records that a checkpoint does not reflect still follows the
// chain (#287). Two honest ways to get there: a record dated inside the window
// reached this node but not the signer before it sealed (the signer then
// refuses it as stale), or this node missed part of the window and, once a
// later checkpoint lands, nobody serves those records any more. Refusing the
// checkpoint left the node stuck on its old membership for good, since every
// later checkpoint names one it refused.
func TestNodeWithRecordsACheckpointDoesNotReflectFollowsTheChain(t *testing.T) {
	cases := map[string]func(f *fixture, peer *Group) (missed Record){
		"record the signer never saw": func(f *fixture, peer *Group) Record {
			late := f.sign(mustIdentity(t), Record{Kind: KindJoin, Invite: new(f.invite(f.founder, nil, 1))})
			if _, err := peer.Apply(late); err != nil {
				t.Fatal(err)
			}
			f.join(mustIdentity(t))
			return late
		},
		"part of the window missed": func(f *fixture, peer *Group) Record {
			held := f.join(mustIdentity(t))
			if _, err := peer.Apply(held); err != nil {
				t.Fatal(err)
			}
			f.join(mustIdentity(t))
			return Record{}
		},
	}
	for name, setup := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t, DefaultPolicy())
			peer := mustAdoptedCopy(t, f.group.Canonical(), nil)
			peer.SetNow(func() time.Time { return time.UnixMilli(f.clockMS) })
			t.Cleanup(func() { _ = peer.Close() })
			missed := setup(f, peer)

			// Two checkpoints while the peer is away: after the second, the
			// founder retires the first window's records.
			first := f.signCheckpoint(t)
			f.join(mustIdentity(t))
			second := f.signCheckpoint(t)

			for _, cp := range []Checkpoint{first, second} {
				if _, err := peer.ApplyCheckpoint(cp); err != nil {
					t.Fatalf("peer refused checkpoint %d: %v", cp.Sequence, err)
				}
			}
			for _, rec := range f.group.PendingFor(peer.Canonical()) {
				if _, err := peer.Apply(rec); err != nil && !errors.Is(err, ErrStale) {
					t.Fatalf("peer refused a served record: %v", err)
				}
			}
			if got := peer.Canonical().ID; got != second.ID {
				t.Fatalf("peer canonical is %d, want %d", peer.Canonical().Sequence, second.Sequence)
			}
			if !sameMembership(peer.State(), f.group.State()) {
				t.Fatalf("peer membership %d members, founder %d", len(peer.State().Members), len(f.group.State().Members))
			}
			if missed.Kind != "" {
				if _, err := f.group.Apply(missed); !errors.Is(err, ErrStale) {
					t.Fatalf("founder applying the record it missed returned %v, want ErrStale", err)
				}
			}
		})
	}
}

// A delegated admin may seal checkpoints, but not one that erases what the
// founder did to it: a later-dated sibling leaving out its own demotion would
// otherwise win the sequence everywhere and keep it an admin. Nodes holding
// the founder's record refuse it, the founder's own included. An admin's
// checkpoint that only lacks a member's record is still adopted.
func TestAdminCheckpointCannotDropAFounderRecord(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	admin := mustIdentity(t)
	f.join(admin)
	f.grantAdmin(f.memberID(admin))
	base := f.signCheckpoint(t)

	demotion := f.grantAdmin()
	f.tick(10)
	kept, _ := Project(base, nil)
	erasing, err := SignCheckpoint(admin, f.info(admin), kept.Checkpoint(f.groupID, base.Sequence+1, base.ID, 0, f.clockMS+5))
	if err != nil {
		t.Fatal(err)
	}
	peer := mustAdoptedCopy(t, base, []Record{demotion})
	t.Cleanup(func() { _ = peer.Close() })
	for name, node := range map[string]*Group{"founder": f.group, "peer holding the demotion": peer} {
		if _, err := node.ApplyCheckpoint(erasing); !errors.Is(err, ErrFounderRecordDropped) {
			t.Fatalf("%s applying the admin's checkpoint returned %v, want ErrFounderRecordDropped", name, err)
		}
		if node.CanAdminister(f.memberID(admin)) {
			t.Fatalf("%s still lets the demoted admin administer", name)
		}
	}

	// The same admin's honest checkpoint that has not seen a member's join.
	joiner := mustIdentity(t)
	join := f.sign(joiner, Record{Kind: KindJoin, Invite: new(f.invite(f.founder, nil, 1))})
	holder := mustAdoptedCopy(t, base, []Record{join})
	t.Cleanup(func() { _ = holder.Close() })
	f.tick(10)
	honest, err := SignCheckpoint(admin, f.info(admin), kept.Checkpoint(f.groupID, base.Sequence+1, base.ID, 0, f.clockMS))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := holder.ApplyCheckpoint(honest); err != nil {
		t.Fatalf("a node holding only a member's record refused the admin's checkpoint: %v", err)
	}
	if holder.Canonical().ID != honest.ID {
		t.Fatal("the admin's checkpoint did not become canonical")
	}
}

// The same erasure held back until the founder has sealed past the demotion:
// by then the demotion sits in history, retired by the founder's next
// checkpoint, and must still count. The withheld sibling is refused, and the
// admin's checkpoint built on it names a previous the founder never took.
func TestWithheldAdminCheckpointCannotDropARetiredFounderRecord(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	admin := mustIdentity(t)
	f.join(admin)
	f.grantAdmin(f.memberID(admin))
	base := f.signCheckpoint(t)

	f.tick(10)
	demotion := f.grantAdmin()
	f.tick(10)
	demoted := f.signCheckpoint(t)
	f.tick(10)
	f.join(mustIdentity(t))
	f.tick(10)
	f.signCheckpoint(t)
	for _, rec := range f.group.Pending() {
		if rec.ID == demotion.ID {
			t.Fatal("fixture did not retire the demotion")
		}
	}

	kept, _ := Project(base, nil)
	sibling, err := SignCheckpoint(admin, f.info(admin), kept.Checkpoint(f.groupID, base.Sequence+1, base.ID, 0, demoted.Timestamp+1))
	if err != nil {
		t.Fatal(err)
	}
	next, err := SignCheckpoint(admin, f.info(admin), kept.Checkpoint(f.groupID, base.Sequence+2, sibling.ID, 0, f.clockMS+1))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.group.ApplyCheckpoint(sibling); !errors.Is(err, ErrFounderRecordDropped) {
		t.Fatalf("withheld sibling returned %v, want ErrFounderRecordDropped", err)
	}
	if _, err := f.group.ApplyCheckpoint(next); !errors.Is(err, ErrUnknownPrevious) {
		t.Fatalf("checkpoint on the withheld sibling returned %v, want ErrUnknownPrevious", err)
	}
	if f.group.CanAdminister(f.memberID(admin)) {
		t.Fatal("the demoted admin administers again")
	}
}

// A node holding only some of the founder's policy changes must not refuse an
// admin's checkpoint carrying the founder's newest policy: the policy records
// are judged by whether they leave the signer an admin, not by the policy this
// node happens to project.
func TestAdminCheckpointWithTheFoundersNewerPolicyIsAdopted(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	admin, other := mustIdentity(t), mustIdentity(t)
	f.join(admin)
	f.join(other)
	f.grantAdmin(f.memberID(admin))
	base := f.signCheckpoint(t)

	f.tick(10)
	widened := f.grantAdmin(f.memberID(admin), f.memberID(other))
	f.tick(10)
	narrowed := f.grantAdmin(f.memberID(admin))
	f.tick(10)
	signing := mustAdoptedCopy(t, base, []Record{widened, narrowed})
	t.Cleanup(func() { _ = signing.Close() })
	cp, signed, err := signing.SignCheckpoint(admin, true)
	if err != nil || !signed {
		t.Fatalf("admin checkpoint: signed=%t err=%v", signed, err)
	}
	peer := mustAdoptedCopy(t, base, []Record{widened})
	t.Cleanup(func() { _ = peer.Close() })
	if _, err := peer.ApplyCheckpoint(cp); err != nil {
		t.Fatalf("a node holding only the earlier founder policy refused the admin's checkpoint: %v", err)
	}
	if peer.Canonical().ID != cp.ID {
		t.Fatal("the admin's checkpoint did not become canonical")
	}
}

// A delegated admin may seal the founder's policy, not write one: a checkpoint
// it signs with another policy than the one before needs the founder's own
// record of exactly that policy, on nodes that never saw a policy record too.
func TestAdminCheckpointNeedsTheFoundersOwnPolicy(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	admin, other := mustIdentity(t), mustIdentity(t)
	f.join(admin)
	f.join(other)
	f.tick(10)
	past := f.grantAdmin(f.memberID(admin), f.memberID(other))
	f.tick(10)
	f.grantAdmin(f.memberID(admin))
	base := f.signCheckpoint(t)

	policy := func(rule string, admins ...entmoot.MemberID) Policy {
		return Policy{JoinRule: rule, CheckpointEvery: base.Policy.CheckpointEvery, Admins: SortAdmins(admins)}
	}
	record := func(by *keystore.Identity, set Policy, at int64) *Record {
		rec := f.sign(by, Record{Kind: KindPolicy, Policy: &set, Timestamp: at})
		return &rec
	}
	adminID, otherID := f.memberID(admin), f.memberID(other)
	kept := base.Policy
	both := policy(JoinRuleInvite, adminID, otherID)
	open := policy(JoinRuleOpen, adminID)
	demoting := policy(JoinRuleInvite, otherID)
	checkpointMS := f.clockMS + 1_000
	set := func(p Policy) *Record { return record(f.founder, p, 0) }
	tampered := cloneRecord(*set(both))
	tampered.Policy.JoinRule = JoinRuleOpen
	leave := f.sign(f.founder, Record{Kind: KindLeave})
	foreign := Record{Kind: KindPolicy, Policy: &both, GroupID: entmoot.GroupID{9}, Actor: f.info(f.founder), Timestamp: f.clockMS}
	foreign, err := SignRecord(f.founder, foreign)
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name     string
		sealed   Policy
		proof    *Record
		held     []Record
		accepted bool
	}{
		{"unchanged, no record", kept, nil, nil, true},
		{"another admin, no record", both, nil, nil, false},
		{"an open group, no record", open, nil, nil, false},
		{"the founder's record", both, set(both), nil, true},
		{"the founder's record names the founder too", both, set(policy(JoinRuleInvite, adminID, otherID, f.memberID(f.founder))), nil, true},
		{"the founder's record of another policy", open, set(both), nil, false},
		{"a record from before the last checkpoint", both, &past, nil, false},
		{"a record dated after the checkpoint", both, record(f.founder, both, checkpointMS+1), nil, false},
		{"a record of the same time that the checkpoint does not cover", both, record(f.founder, both, checkpointMS), nil, false},
		{"a record the admin signed", both, record(admin, both, 0), nil, false},
		{"a changed record", policy(JoinRuleOpen, adminID, otherID), &tampered, nil, false},
		{"a record of another kind", kept, &leave, nil, false},
		{"a record of another group", both, &foreign, nil, false},
		{"the signer sealing its own demotion", demoting, set(demoting), nil, false},
		{"unchanged, but this node holds a newer policy", kept, nil, []Record{*set(both)}, false},
		{"an older record than this node holds", both, set(both), []Record{*set(open)}, false},
		{"a newer record than this node holds", open, set(open), []Record{past, *record(f.founder, both, f.clockMS-5)}, true},
		{"the policy was changed and set back", kept, set(kept), []Record{*record(f.founder, both, f.clockMS-5)}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state, _ := Project(base, nil)
			state.Policy = tc.sealed
			body := state.Checkpoint(f.groupID, base.Sequence+1, base.ID, 0, checkpointMS)
			body.FounderPolicy = tc.proof
			peer, err := Adopt(t.TempDir(), base)
			if err != nil {
				t.Fatal(err)
			}
			defer peer.Close()
			for _, rec := range tc.held {
				if _, err := peer.Apply(rec); err != nil && !errors.Is(err, ErrStale) {
					t.Fatal(err)
				}
			}
			cp, err := SignCheckpoint(admin, f.info(admin), body)
			if err == nil {
				_, err = peer.ApplyCheckpoint(cp)
			}
			if tc.accepted && (err != nil || !samePolicy(peer.Canonical().Policy, tc.sealed)) {
				t.Fatalf("refused: %v", err)
			}
			if !tc.accepted && !errors.Is(err, entmoot.ErrRosterReject) {
				t.Fatalf("not refused: %v", err)
			}
		})
	}
}

// A node that knows the founder's policy only from the founder's checkpoint
// must not go back to an admin's later sibling with the old one, whatever
// arrives first and however far the admin's branch reaches.
func TestFoundersCheckpointOverrulesAnAdminsOldPolicy(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	admin, other := mustIdentity(t), mustIdentity(t)
	f.join(admin)
	f.join(other)
	f.grantAdmin(f.memberID(admin))
	base := f.signCheckpoint(t)
	f.tick(10)
	replaced := f.grantAdmin(f.memberID(admin), f.memberID(other))
	f.tick(10)
	first := f.grantAdmin(f.memberID(other))
	sealed := f.signCheckpoint(t)
	f.tick(10)
	second := f.grantAdmin(f.memberID(admin), f.memberID(other))

	old := f.signOn(t, admin, base, base.Policy, nil)
	longer := f.signOn(t, admin, old, base.Policy, nil)
	takenOver := f.signOn(t, f.founder, longer, base.Policy, nil)
	besideIt := f.signOn(t, admin, longer, base.Policy, nil)
	between := f.signOn(t, admin, base, policyOf(replaced, f.memberID(f.founder)), &replaced)
	newer := f.signOn(t, admin, base, policyOf(second, f.memberID(f.founder)), &second)
	afterNewer := f.signOn(t, admin, newer, newer.Policy, nil)
	if !coveredBy(sealed, replaced) || !coveredBy(sealed, first) || coveredBy(sealed, second) {
		t.Fatal("fixture: the founder's checkpoint does not lie between its two policies")
	}

	for _, tc := range []struct {
		name   string
		branch []Checkpoint
		want   Checkpoint
	}{
		{"a later sibling with the old policy", []Checkpoint{old}, sealed},
		{"a longer branch with the old policy", []Checkpoint{old, longer}, sealed},
		{"a sibling with a record the founder replaced before sealing", []Checkpoint{between}, sealed},
		{"a branch the founder signed on top of", []Checkpoint{old, longer, takenOver}, takenOver},
		{"an admin's later sibling of what the founder signed on top", []Checkpoint{old, longer, takenOver, besideIt}, besideIt},
		{"a sibling with a newer record of the founder", []Checkpoint{newer}, newer},
		{"a branch that goes on from a newer record", []Checkpoint{newer, afterNewer}, afterNewer},
	} {
		for order, checkpoints := range map[string][]Checkpoint{
			"founder first": append([]Checkpoint{sealed}, tc.branch...),
			"founder last":  append(slices.Clone(tc.branch), sealed),
		} {
			t.Run(tc.name+", "+order, func(t *testing.T) {
				peer := mustAdoptedCopy(t, base, nil)
				defer peer.Close()
				for _, cp := range checkpoints {
					if _, err := peer.ApplyCheckpoint(cp); err != nil {
						t.Fatal(err)
					}
				}
				if got := peer.Canonical(); got.ID != tc.want.ID {
					t.Fatalf("canonical is checkpoint %d by the founder=%t, want %d by the founder=%t",
						got.Sequence, founderSigned(got), tc.want.Sequence, founderSigned(tc.want))
				}
			})
		}
	}
}

// signOn signs a checkpoint after previous with a policy of the caller's
// choice, whatever this node's own group holds.
func (f *fixture) signOn(t *testing.T, by *keystore.Identity, previous Checkpoint, policy Policy, proof *Record) Checkpoint {
	t.Helper()
	f.tick(10)
	state, _ := Project(previous, nil)
	state.Policy = policy
	body := state.Checkpoint(f.groupID, previous.Sequence+1, previous.ID, 0, f.clockMS)
	body.FounderPolicy = proof
	cp, err := SignCheckpoint(by, f.info(by), body)
	if err != nil {
		t.Fatal(err)
	}
	return cp
}

// A store of an earlier version can follow a branch that no longer counts. The
// writer chooses again when it opens the store, as a new node would, and not
// only when the next checkpoint arrives.
func TestWriterLeavesAnOverruledBranchOfAnEarlierVersion(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	admin, other := mustIdentity(t), mustIdentity(t)
	f.join(admin)
	f.join(other)
	f.grantAdmin(f.memberID(admin))
	base := f.signCheckpoint(t)
	f.tick(10)
	f.grantAdmin(f.memberID(admin), f.memberID(other))
	sealed := f.signCheckpoint(t)
	old := f.signOn(t, admin, base, base.Policy, nil)
	longer := f.signOn(t, admin, old, base.Policy, nil)

	root := t.TempDir()
	node, err := Adopt(root, base)
	if err != nil {
		t.Fatal(err)
	}
	for _, cp := range []Checkpoint{sealed, old, longer} {
		if _, err := node.ApplyCheckpoint(cp); err != nil {
			t.Fatal(err)
		}
	}
	tx, err := node.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if err := setCanonicalTx(context.Background(), tx, f.groupID, longer.ID); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	reopen := func(want Checkpoint) {
		t.Helper()
		if err := node.Close(); err != nil {
			t.Fatal(err)
		}
		if node, err = Open(root, f.groupID); err != nil {
			t.Fatal(err)
		}
		if got := node.Canonical(); got.ID != want.ID {
			t.Fatalf("the store names checkpoint %d by the founder=%t, want %d", got.Sequence, founderSigned(got), want.Sequence)
		}
	}
	reopen(longer)
	if err := node.ClaimWriter(); err != nil {
		t.Fatal(err)
	}
	if got := node.Canonical(); got.ID != sealed.ID {
		t.Fatalf("the writer stays on checkpoint %d, want the founder's", got.Sequence)
	}
	reopen(sealed)
	_ = node.Close()
}

// An admin whose own branch reaches further than the founder's checkpoint does
// not go on signing a policy the founder has replaced: no node would follow.
func TestAdminDoesNotSignAPolicyTheFounderReplaced(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	admin, other := mustIdentity(t), mustIdentity(t)
	f.join(admin)
	f.join(other)
	f.grantAdmin(f.memberID(admin))
	base := f.signCheckpoint(t)
	node := mustAdoptedCopy(t, base, nil)
	t.Cleanup(func() { _ = node.Close() })
	for range 2 {
		if _, signed, err := node.SignCheckpoint(admin, true); err != nil || !signed {
			t.Fatalf("admin checkpoint: signed=%t err=%v", signed, err)
		}
	}
	ahead := node.Canonical()

	f.tick(10)
	f.grantAdmin(f.memberID(admin), f.memberID(other))
	sealed := f.signCheckpoint(t)
	if _, err := node.ApplyCheckpoint(sealed); err != nil {
		t.Fatal(err)
	}
	if sealed.Timestamp <= ahead.Timestamp || node.Canonical().ID != ahead.ID {
		t.Fatal("fixture: the admin's branch is not ahead of an otherwise newer founder checkpoint")
	}
	f.tick(10)
	join := f.sign(mustIdentity(t), Record{Kind: KindJoin, Invite: new(f.invite(f.founder, nil, 1))})
	if _, err := node.Apply(join); err != nil {
		t.Fatal(err)
	}
	if _, signed, err := node.SignCheckpoint(admin, true); signed || !errors.Is(err, ErrNotAuthorised) {
		t.Fatalf("admin checkpoint: signed=%t err=%v, want a refusal", signed, err)
	}
	if node.Canonical().ID != ahead.ID {
		t.Fatal("the refused checkpoint changed the canonical one")
	}
}

// Records retired by earlier checkpoints are found by time, also when a late
// record or a restart brings them in out of order.
func TestRetiredRecordsAreFoundByTime(t *testing.T) {
	g := &Group{history: map[entmoot.RosterEntryID]Record{}}
	at := func(ms int64, id byte) Record { return Record{ID: entmoot.RosterEntryID{id}, Timestamp: ms} }
	g.retireLocked([]Record{at(30, 3), at(10, 1), at(20, 2)})
	if got := g.retiredBetweenLocked(10, 20); len(got) != 2 || got[0].ID[0] != 1 || got[1].ID[0] != 2 {
		t.Fatalf("records from 10 to 20: %v, want 1 and 2", got)
	}
	g.retireLocked([]Record{at(40, 4), at(50, 5)})
	g.retireLocked([]Record{at(20, 6), at(40, 4)})
	var got []byte
	for _, rec := range g.retiredBetweenLocked(20, 40) {
		got = append(got, rec.ID[0])
	}
	slices.Sort(got)
	if !slices.Equal(got, []byte{2, 3, 4, 6}) {
		t.Fatalf("records from 20 to 40: %v, want 2 3 4 6", got)
	}
	if got := g.retiredBetweenLocked(51, 60); len(got) != 0 {
		t.Fatalf("records after the last one: %v", got)
	}
}

func (f *fixture) signCheckpoint(t *testing.T) Checkpoint {
	t.Helper()
	f.tick(10)
	cp, signed, err := f.group.SignCheckpoint(f.founder, true)
	if err != nil || !signed {
		t.Fatalf("sign checkpoint: signed=%t err=%v", signed, err)
	}
	return cp
}

// A checkpoint that arrives for a sequence the group has already passed — what
// a node coming back from a partition produces — must not pull the canonical
// checkpoint backwards. It used to: the walk picked the best child at each
// step, so the late sibling beat the one its successors were built on, the
// walk stopped there because nothing chained onto it, and the membership the
// later checkpoints carried was retired and gone.
func TestLateCheckpointForAPassedSequenceDoesNotRewindMembership(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	admin := mustIdentity(t)
	f.join(admin)
	f.grantAdmin(f.memberID(admin))
	f.tick(10)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("grant checkpoint: signed=%t err=%v", signed, err)
	}
	base := f.group.Canonical()

	// The admin checkpoints the next two sequences, folding in two members.
	firstMember, secondMember := mustIdentity(t), mustIdentity(t)
	f.tick(10)
	f.join(firstMember)
	f.tick(10)
	if _, signed, err := f.group.SignCheckpoint(admin, true); err != nil || !signed {
		t.Fatalf("admin checkpoint: signed=%t err=%v", signed, err)
	}
	f.tick(10)
	f.join(secondMember)
	f.tick(10)
	if _, signed, err := f.group.SignCheckpoint(admin, true); err != nil || !signed {
		t.Fatalf("second admin checkpoint: signed=%t err=%v", signed, err)
	}
	head := f.group.Canonical()
	if head.Sequence != base.Sequence+2 {
		t.Fatalf("canonical sequence = %d, want %d", head.Sequence, base.Sequence+2)
	}

	// Now the founder's own checkpoint for the sequence the admin already
	// passed arrives. It is perfectly valid, and preferred at its own
	// sequence, but it is not where the group is.
	stale, _ := Project(base, nil)
	staleBody := stale.Checkpoint(f.groupID, base.Sequence+1, base.ID, 0, base.Timestamp+1)
	staleSigned, err := SignCheckpoint(f.founder, f.info(f.founder), staleBody)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.group.ApplyCheckpoint(staleSigned); err != nil {
		t.Fatalf("a valid checkpoint for a passed sequence was refused: %v", err)
	}
	if got := f.group.Canonical().Sequence; got != head.Sequence {
		t.Fatalf("canonical rewound to sequence %d, want %d", got, head.Sequence)
	}
	for _, member := range []*keystore.Identity{admin, firstMember, secondMember} {
		if !f.group.IsMemberID(f.memberID(member)) {
			t.Fatalf("member %s was lost", f.memberID(member).String())
		}
	}
}

// A node that joined after the group retired its early checkpoints holds no
// sequence zero at all. Its chain must still advance, which is why the anchor
// is the oldest checkpoint held rather than the sequence-zero one.
func TestANodeWithoutSequenceZeroKeepsCheckpointing(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	f.join(mustIdentity(t))
	f.tick(10)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("first checkpoint: signed=%t err=%v", signed, err)
	}
	// A joiner adopts the group as it stands: sequence 1, no zero behind it.
	joined, err := Adopt(t.TempDir(), f.group.Canonical())
	if err != nil {
		t.Fatal(err)
	}
	defer joined.Close()
	if joined.Canonical().Sequence == 0 {
		t.Fatal("the fixture adopted a sequence-zero checkpoint, so the test proves nothing")
	}

	// It then follows the group forward. Each step has to become canonical, or
	// this node is frozen at the checkpoint it adopted.
	for round := 0; round < 3; round++ {
		f.tick(10)
		newcomer := mustIdentity(t)
		f.join(newcomer)
		f.tick(10)
		checkpoint, signed, err := f.group.SignCheckpoint(f.founder, true)
		if err != nil || !signed {
			t.Fatalf("round %d: signed=%t err=%v", round, signed, err)
		}
		for _, rec := range f.group.Pending() {
			if _, err := joined.Apply(rec); err != nil && !errors.Is(err, ErrStale) {
				t.Fatalf("round %d: apply record: %v", round, err)
			}
		}
		if _, err := joined.ApplyCheckpoint(checkpoint); err != nil {
			t.Fatalf("round %d: apply checkpoint: %v", round, err)
		}
		if got := joined.Canonical().ID; got != checkpoint.ID {
			t.Fatalf("round %d: canonical is %s, want %s", round, got, checkpoint.ID)
		}
		if !joined.IsMemberID(f.memberID(newcomer)) {
			t.Fatalf("round %d: the newcomer never arrived", round)
		}
	}
}

// Adoption is the one moment a node has nothing of its own to check against,
// so it accepts only the founder's signature: an admin-signed checkpoint would
// have to be taken on the strength of its own claim about who the admins are.
func TestAdoptRefusesACheckpointTheFounderDidNotSign(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	admin := mustIdentity(t)
	f.join(admin)
	f.grantAdmin(f.memberID(admin))
	f.tick(10)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("base checkpoint: signed=%t err=%v", signed, err)
	}
	f.tick(10)
	f.join(mustIdentity(t))
	f.tick(10)
	adminSigned, signed, err := f.group.SignCheckpoint(admin, true)
	if err != nil || !signed {
		t.Fatalf("admin checkpoint: signed=%t err=%v", signed, err)
	}
	group, err := Adopt(t.TempDir(), adminSigned)
	if err == nil {
		_ = group.Close()
		t.Fatal("an admin-signed checkpoint was adopted as a starting point")
	}
	if !errors.Is(err, ErrNotAuthorised) {
		t.Fatalf("refusal was %v, want ErrNotAuthorised", err)
	}
	// The founder's own checkpoint at that sequence is adoptable, so the rule
	// refuses the signature rather than the sequence.
	founderSigned, signed, err := f.group.SignCheckpoint(f.founder, true)
	if err != nil || !signed {
		t.Fatalf("founder checkpoint: signed=%t err=%v", signed, err)
	}
	adopted, err := Adopt(t.TempDir(), founderSigned)
	if err != nil {
		t.Fatalf("the founder's checkpoint was not adoptable: %v", err)
	}
	defer adopted.Close()
}

// A timestamp is not authority. Records merge in timestamp order, so a member
// that dates one far ahead would win every contest about itself until that
// date arrives: re-admitting itself over a removal, or keeping a membership it
// has already left. Nothing in the record itself says it may do that, so the
// reading node bounds it against its own clock.
func TestFutureDatedRecordCannotOutrankARemoval(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	evicted := mustIdentity(t)
	invite := f.invite(f.founder, evicted, 4)
	f.joinWith(evicted, invite)
	if !f.group.IsMemberID(f.memberID(evicted)) {
		t.Fatal("the fixture never admitted the member")
	}
	f.tick(10)
	if _, err := f.group.SignRecord(f.founder, Record{Kind: KindRemove, Subject: f.info(evicted)}); err != nil {
		t.Fatal(err)
	}
	if f.group.IsMemberID(f.memberID(evicted)) {
		t.Fatal("the removal did not take effect")
	}

	// A join dated a day ahead, redeeming the invite it still holds. Under
	// timestamp order alone this beats the removal and puts it back.
	future := f.sign(evicted, Record{
		Kind:      KindJoin,
		Invite:    &invite,
		Timestamp: f.clockMS + (24 * time.Hour).Milliseconds(),
	})
	if _, err := f.group.Apply(future); !errors.Is(err, entmoot.ErrRosterReject) {
		t.Fatalf("a record dated a day ahead was accepted: %v", err)
	}
	if f.group.IsMemberID(f.memberID(evicted)) {
		t.Fatal("a future-dated join re-admitted a removed member")
	}
	// A record inside the tolerated drift still applies, so the bound is a
	// clock check and not a ban on rejoining.
	f.tick(10)
	near := f.sign(evicted, Record{
		Kind:      KindJoin,
		Invite:    &invite,
		Timestamp: f.clockMS + (time.Minute).Milliseconds(),
	})
	if _, err := f.group.Apply(near); err != nil {
		t.Fatalf("a record one minute ahead was refused: %v", err)
	}
	if !f.group.IsMemberID(f.memberID(evicted)) {
		t.Fatal("a valid rejoin was not applied")
	}
}

// TestFounderIssuesAfterLeavingWhileADemotedAdminCannot pins the asymmetry the
// documentation states. CanAdminister answers the founder before it looks at
// Members or Banned, so a founder that removed itself can still authorise an
// invite; a delegated admin cannot, because its authority is exactly its
// membership plus its delegation. Writing "the issuer must be a current
// member" flattened the two, which is how the docs came to describe a rule the
// code does not have.
func TestFounderIssuesAfterLeavingWhileADemotedAdminCannot(t *testing.T) {
	policy := DefaultPolicy()
	policy.JoinRule = JoinRuleOpen
	f := newFixture(t, policy)

	admin := mustIdentity(t)
	f.apply(f.sign(admin, Record{Kind: KindJoin}))
	adminPolicy := policy
	adminPolicy.Admins = []entmoot.MemberID{f.memberID(admin)}
	f.apply(f.sign(f.founder, Record{Kind: KindPolicy, Policy: &adminPolicy}))
	if !f.group.CanAdminister(f.memberID(admin)) {
		t.Fatal("the delegated admin did not gain authority")
	}

	// The founder stands down.
	f.apply(f.sign(f.founder, Record{Kind: KindLeave}))
	if f.group.IsMemberID(f.memberID(f.founder)) {
		t.Fatal("the founder is still a member, so this does not test the case")
	}
	if !f.group.CanAdminister(f.memberID(f.founder)) {
		t.Fatal("a founder that left lost the authority to issue invites")
	}

	// The admin is removed, which takes its authority with it.
	f.apply(f.sign(f.founder, Record{Kind: KindRemove, Subject: f.info(admin)}))
	if f.group.CanAdminister(f.memberID(admin)) {
		t.Fatal("a removed admin kept the authority to issue invites")
	}
}

// A founder that is no longer a member must not stop the group's checkpoints:
// without them history is never retired and a revoked invite is never final.
func TestCheckpointsContinueAfterTheFounderDeparts(t *testing.T) {
	for _, tc := range []struct {
		name   string
		depart func(f *fixture) Record
	}{
		{"leave", func(*fixture) Record { return Record{Kind: KindLeave} }},
		{"rekey", func(f *fixture) Record { return Record{Kind: KindRekey, Subject: f.info(mustIdentity(f.t))} }},
		{"remove", func(f *fixture) Record { return Record{Kind: KindRemove, Subject: f.info(f.founder)} }},
		{"ban", func(f *fixture) Record { return Record{Kind: KindRemove, Subject: f.info(f.founder), Banned: true} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, DefaultPolicy())
			admin := mustIdentity(t)
			f.join(admin)
			policy := f.group.Policy()
			policy.Admins = []entmoot.MemberID{f.memberID(admin)}
			f.apply(f.sign(f.founder, Record{Kind: KindPolicy, Policy: &policy}))
			if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
				t.Fatalf("checkpoint before the founder departs: signed=%t err=%v", signed, err)
			}
			peer := mustAdoptedCopy(t, f.group.Canonical(), nil)

			f.apply(f.sign(f.founder, tc.depart(f)))
			if f.group.IsMemberID(f.memberID(f.founder)) {
				t.Fatal("the founder is still a member, so this does not test the case")
			}
			follow := func(what string, cp Checkpoint, signed bool, err error) {
				t.Helper()
				if err != nil || !signed {
					t.Fatalf("%s: signed=%t err=%v", what, signed, err)
				}
				if _, err := peer.ApplyCheckpoint(cp); err != nil {
					t.Fatalf("%s: another node refuses it: %v", what, err)
				}
				if peer.Canonical().ID != cp.ID || peer.IsMemberID(f.memberID(f.founder)) {
					t.Fatalf("%s: another node did not follow it", what)
				}
			}
			cp, signed, err := f.group.SignCheckpoint(admin, true)
			follow("the admin's checkpoint", cp, signed, err)

			invite := f.invite(f.founder, nil, 1)
			revoke := f.sign(f.founder, Record{Kind: KindRevokeInvite, InviteNonce: invite.Nonce})
			f.apply(revoke)
			cp, signed, err = f.group.SealThrough(f.founder, revoke.Timestamp)
			follow("the founder's seal", cp, signed, err)

			// A newcomer starts from the founder's checkpoint, and a restart
			// reads it from the store.
			if newcomer := mustAdoptedCopy(t, cp, nil); !newcomer.IsMemberID(f.memberID(admin)) {
				t.Fatal("a newcomer lost the admin")
			}
			if err := f.group.Close(); err != nil {
				t.Fatal(err)
			}
			reopened, err := Open(f.root, f.groupID)
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			defer reopened.Close()
			if reopened.Canonical().ID != cp.ID {
				t.Fatal("the reopened group is not at the founder's seal")
			}
		})
	}
}

// Only the founder ends its own membership. An admin's checkpoint that drops or
// bans it needs the founder's own record of that, from after the checkpoint
// before it, also on a node that holds no records.
func TestAdminCheckpointNeedsTheFoundersOwnDeparture(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	admin := mustIdentity(t)
	f.join(admin)
	past := f.sign(f.founder, Record{Kind: KindLeave})
	f.apply(past)
	f.join(f.founder)
	f.grantAdmin(f.memberID(admin))
	barred := mustIdentity(t)
	f.join(barred)
	f.apply(f.sign(f.founder, Record{Kind: KindRemove, Subject: f.info(barred), Banned: true}))
	f.tick(10)
	base := f.signCheckpoint(t)
	founderID := f.memberID(f.founder)
	if _, listed := base.member(founderID); !listed {
		t.Fatal("the founder did not come back, so this does not test the case")
	}

	leave := f.sign(f.founder, Record{Kind: KindLeave})
	ban := f.sign(f.founder, Record{Kind: KindRemove, Subject: f.info(f.founder), Banned: true})
	removesOther := f.sign(f.founder, Record{Kind: KindRemove, Subject: f.info(admin)})
	byAdmin := f.sign(admin, Record{Kind: KindRemove, Subject: f.info(f.founder), Banned: true})
	toMember := f.sign(f.founder, Record{Kind: KindRekey, Subject: f.info(admin)})
	toBarred := f.sign(f.founder, Record{Kind: KindRekey, Subject: f.info(barred)})
	toNew := f.sign(f.founder, Record{Kind: KindRekey, Subject: f.info(mustIdentity(t))})
	tampered := cloneRecord(leave)
	tampered.Timestamp++
	checkpointMS := f.clockMS + 5
	sameTime := f.sign(f.founder, Record{Kind: KindLeave, Timestamp: checkpointMS})
	later := f.sign(f.founder, Record{Kind: KindLeave, Timestamp: checkpointMS + 1_000})

	for _, tc := range []struct {
		name      string
		departure *Record
		banned    bool
		accepted  bool
	}{
		{"no record", nil, false, false},
		{"no record, banned", nil, true, false},
		{"a leave from before the founder came back", &past, false, false},
		{"a leave dated after the checkpoint", &later, false, false},
		{"a leave of the same time that the checkpoint does not cover", &sameTime, false, false},
		{"a rekey to somebody who is already a member", &toMember, false, false},
		{"a rekey to a banned identity", &toBarred, false, false},
		{"a rekey to a new identity", &toNew, false, true},
		{"a changed record", &tampered, false, false},
		{"the founder removing somebody else", &removesOther, false, false},
		{"the admin's own ban of the founder", &byAdmin, true, false},
		{"a leave, but banned", &leave, true, false},
		{"the founder's leave", &leave, false, true},
		{"the founder's ban of itself", &ban, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state, _ := Project(base, nil)
			delete(state.Members, founderID)
			if tc.banned {
				state.Banned[founderID] = struct{}{}
			}
			body := state.Checkpoint(f.groupID, base.Sequence+1, base.ID, 0, checkpointMS)
			body.FounderDeparture = tc.departure
			peer := mustAdoptedCopy(t, base, nil)
			cp, err := SignCheckpoint(admin, f.info(admin), body)
			if err == nil {
				_, err = peer.ApplyCheckpoint(cp)
			}
			if tc.accepted && err != nil {
				t.Fatalf("refused: %v", err)
			}
			if !tc.accepted && !errors.Is(err, ErrNotAuthorised) && !errors.Is(err, entmoot.ErrRosterReject) {
				t.Fatalf("not refused: %v", err)
			}
			if got := peer.IsMemberID(founderID); got == tc.accepted {
				t.Fatalf("founder is a member = %t", got)
			}
		})
	}

	// A checkpoint that needs no proof carries none: nothing would judge it.
	for name, by := range map[string]*keystore.Identity{"an admin": admin, "the founder": f.founder} {
		t.Run("a departure that "+name+" does not need", func(t *testing.T) {
			state, _ := Project(base, nil)
			dropped := by == f.founder
			if dropped {
				delete(state.Members, founderID)
			}
			body := state.Checkpoint(f.groupID, base.Sequence+1, base.ID, 0, checkpointMS)
			body.FounderDeparture = &leave
			cp, err := SignCheckpoint(by, f.info(by), body)
			if err != nil {
				t.Fatal(err)
			}
			peer := mustAdoptedCopy(t, base, nil)
			defer peer.Close()
			if _, err := peer.ApplyCheckpoint(cp); !errors.Is(err, entmoot.ErrRosterReject) {
				t.Fatalf("not refused: %v", err)
			}
		})
	}
}

// Nothing in the last checkpoint shows that the founder could move to an
// identity that was still a member there. An admin is told that the founder
// must sign, and the founder's checkpoint is followed.
func TestFounderSignsItsMoveToAnIdentityFreedSince(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	admin, destination := mustIdentity(t), mustIdentity(t)
	f.join(admin)
	f.join(destination)
	f.grantAdmin(f.memberID(admin))
	base := f.signCheckpoint(t)
	peer := mustAdoptedCopy(t, base, nil)
	t.Cleanup(func() { _ = peer.Close() })

	f.apply(f.sign(destination, Record{Kind: KindLeave}))
	f.apply(f.sign(f.founder, Record{Kind: KindRekey, Subject: f.info(destination)}))
	if f.group.IsMemberID(f.memberID(f.founder)) {
		t.Fatal("the founder did not move, so this does not test the case")
	}
	_, signed, err := f.group.SignCheckpoint(admin, true)
	if signed || !errors.Is(err, ErrNotAuthorised) || !strings.Contains(err.Error(), "the founder must sign") {
		t.Fatalf("admin checkpoint: signed=%t err=%v, want to be told that the founder must sign", signed, err)
	}
	cp := f.signCheckpoint(t)
	if _, err := peer.ApplyCheckpoint(cp); err != nil {
		t.Fatalf("another node refuses the founder's checkpoint: %v", err)
	}
}

func TestFirstCheckpointMustListTheFounder(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	first := f.group.Canonical()
	first.Members = []entmoot.NodeInfo{f.info(mustIdentity(t))}
	signed, err := SignCheckpoint(f.founder, f.info(f.founder), first)
	if err == nil {
		err = VerifyCheckpoint(signed)
	}
	if !errors.Is(err, entmoot.ErrRosterReject) {
		t.Fatalf("a first checkpoint without the founder: %v", err)
	}
}

// Retirement is irreversible, so the coverage bound may not move backwards AT
// ONE SEQUENCE. A second chain dated behind one whose records were already
// deleted used to win the sequence - the sibling rule preferred the earlier
// timestamp - and the membership those records carried went with them: a
// member that had properly joined simply vanished, on every node,
// deterministically.
//
// This pins that sequence only. A branch that reaches FURTHER while dated
// earlier still wins, because the walk ranks reach before this rule; see the
// KNOWN GAP on settleCanonicalLocked, and do not read this test as the
// general invariant.
func TestALaterChainDoesNotLoseAMemberToAnEarlierSibling(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	joiner := mustIdentity(t)

	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("base checkpoint: signed=%t err=%v", signed, err)
	}
	base := f.group.Canonical()
	f.tick(1_000)
	f.join(joiner)
	f.tick(1_000)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("folding checkpoint: signed=%t err=%v", signed, err)
	}
	f.tick(1_000)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("retiring checkpoint: signed=%t err=%v", signed, err)
	}
	head := f.group.Canonical()
	if !f.group.IsMemberID(f.memberID(joiner)) || len(f.group.Pending()) != 0 {
		t.Fatalf("fixture did not retire the join: member=%v pending=%d",
			f.group.IsMemberID(f.memberID(joiner)), len(f.group.Pending()))
	}

	// The other chain: two founder-signed siblings dated earlier, carrying the
	// membership as it stood before the join. Both are valid on their own.
	previous := base
	for sequence := base.Sequence + 1; sequence <= head.Sequence; sequence++ {
		body := previous
		body.ID = entmoot.RosterEntryID{}
		body.Sequence = sequence
		body.Previous = previous.ID
		body.Timestamp = previous.Timestamp + 1
		body.Covered = 0
		body.Members = []entmoot.NodeInfo{f.info(f.founder)}
		body.Signature = nil
		signed, err := SignCheckpoint(f.founder, f.info(f.founder), body)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.group.ApplyCheckpoint(signed); err != nil {
			t.Fatalf("sibling at sequence %d was refused: %v", sequence, err)
		}
		previous = signed
	}

	if got := f.group.Canonical().Timestamp; got < head.Timestamp {
		t.Fatalf("canonical moved back in time, from %d to %d", head.Timestamp, got)
	}
	if !f.group.IsMemberID(f.memberID(joiner)) {
		t.Fatal("the group forgot a member it admitted")
	}
}

// The same rule against the strongest possible sibling: one the FOUNDER
// signed, dated earlier than the admin-signed chain the group is on. Founder
// preference is a tie-break, not a licence to move the coverage bound back at
// this sequence - preferring it first lost the member the admins' chain had
// folded in.
func TestAnEarlierFounderSiblingDoesNotRewindAnAdminChain(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	admin := mustIdentity(t)
	f.join(admin)
	f.grantAdmin(f.memberID(admin))
	f.tick(10)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("base checkpoint: signed=%t err=%v", signed, err)
	}
	base := f.group.Canonical()

	// The admin folds a joiner in and then retires the record behind it.
	joiner := mustIdentity(t)
	f.tick(1_000)
	f.join(joiner)
	f.tick(1_000)
	if _, signed, err := f.group.SignCheckpoint(admin, true); err != nil || !signed {
		t.Fatalf("admin checkpoint: signed=%t err=%v", signed, err)
	}
	f.tick(1_000)
	if _, signed, err := f.group.SignCheckpoint(admin, true); err != nil || !signed {
		t.Fatalf("second admin checkpoint: signed=%t err=%v", signed, err)
	}
	head := f.group.Canonical()
	if len(f.group.Pending()) != 0 || !f.group.IsMemberID(f.memberID(joiner)) {
		t.Fatalf("fixture did not retire the join: pending=%d member=%v",
			len(f.group.Pending()), f.group.IsMemberID(f.memberID(joiner)))
	}

	// The founder's own chain for the same sequences, dated earlier and
	// without the joiner.
	previous := base
	for sequence := base.Sequence + 1; sequence <= head.Sequence; sequence++ {
		body := previous
		body.ID = entmoot.RosterEntryID{}
		body.Sequence = sequence
		body.Previous = previous.ID
		body.Timestamp = previous.Timestamp + 1
		body.Covered = 0
		body.Members = []entmoot.NodeInfo{f.info(f.founder), f.info(admin)}
		sortCheckpointMembers(&body)
		body.Signature = nil
		signed, err := SignCheckpoint(f.founder, f.info(f.founder), body)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.group.ApplyCheckpoint(signed); err != nil {
			t.Fatalf("founder sibling at sequence %d was refused: %v", sequence, err)
		}
		previous = signed
	}

	if got := f.group.Canonical().Timestamp; got < head.Timestamp {
		t.Fatalf("an earlier founder-signed chain pulled the bound back, from %d to %d", head.Timestamp, got)
	}
	if !f.group.IsMemberID(f.memberID(joiner)) {
		t.Fatal("the group forgot a member the admin chain admitted")
	}
}

// The tie-break itself, in both id orders. The behavioural test above cannot
// pin it: at one timestamp the loser is decided by id, and whether the
// founder's id happens to sort first depends on a freshly generated key, so
// dropping the signer clause passed or failed by luck.
func TestFounderSignsTheTieWhicheverIDSortsFirst(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	admin := mustIdentity(t)
	founderInfo, adminInfo := f.info(f.founder), f.info(admin)

	for _, order := range []string{"founder id first", "admin id first"} {
		founderCP := Checkpoint{Sequence: 4, Timestamp: 5_000, Founder: founderInfo, Signer: founderInfo}
		adminCP := Checkpoint{Sequence: 4, Timestamp: 5_000, Founder: founderInfo, Signer: adminInfo}
		if order == "founder id first" {
			founderCP.ID = entmoot.RosterEntryID{0x01}
			adminCP.ID = entmoot.RosterEntryID{0x02}
		} else {
			founderCP.ID = entmoot.RosterEntryID{0x02}
			adminCP.ID = entmoot.RosterEntryID{0x01}
		}
		if !checkpointBeats(founderCP, adminCP) {
			t.Fatalf("%s: the admin's checkpoint beat the founder's at one timestamp", order)
		}
		if checkpointBeats(adminCP, founderCP) {
			t.Fatalf("%s: the comparison is not antisymmetric", order)
		}
	}

	// And the bound still decides ahead of the signer: an admin's later
	// checkpoint beats the founder's earlier one.
	later := Checkpoint{ID: entmoot.RosterEntryID{0x09}, Sequence: 4, Timestamp: 6_000, Founder: founderInfo, Signer: adminInfo}
	earlier := Checkpoint{ID: entmoot.RosterEntryID{0x01}, Sequence: 4, Timestamp: 5_000, Founder: founderInfo, Signer: founderInfo}
	if !checkpointBeats(later, earlier) {
		t.Fatal("an earlier founder-signed checkpoint beat a later one, which moves the coverage bound back")
	}
}

// Who to ask for records when the projection itself is what went wrong. If
// this node's coverage bound moves backwards, the members it just lost are
// the peers holding the records that restore them, so a list drawn from the
// current projection alone can never ask for them back.
func TestReachableMemberInfosKeepsMembersTheProjectionLost(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	joiner := mustIdentity(t)
	joinerID := f.memberID(joiner)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("base checkpoint: signed=%t err=%v", signed, err)
	}
	base := f.group.Canonical()
	f.tick(1_000)
	f.join(joiner)
	f.tick(1_000)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("folding checkpoint: signed=%t err=%v", signed, err)
	}
	f.tick(1_000)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("retiring checkpoint: signed=%t err=%v", signed, err)
	}
	head := f.group.Canonical()
	if !f.group.IsMemberID(joinerID) || len(f.group.Pending()) != 0 {
		t.Fatalf("fixture did not retire the join: member=%v pending=%d",
			f.group.IsMemberID(joinerID), len(f.group.Pending()))
	}

	// A branch forking from the base that reaches one sequence further while
	// dated earlier, and without the joiner: it wins, and the record that
	// would restore the joiner is already deleted.
	previous := base
	for sequence := base.Sequence + 1; sequence <= head.Sequence+1; sequence++ {
		body := previous
		body.ID = entmoot.RosterEntryID{}
		body.Sequence = sequence
		body.Previous = previous.ID
		body.Timestamp = previous.Timestamp + 1
		body.Covered = 0
		body.Members = []entmoot.NodeInfo{f.info(f.founder)}
		body.Signature = nil
		signed, err := SignCheckpoint(f.founder, f.info(f.founder), body)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.group.ApplyCheckpoint(signed); err != nil {
			t.Fatalf("branch at sequence %d: %v", sequence, err)
		}
		previous = signed
	}
	if f.group.IsMemberID(joinerID) {
		t.Fatal("the fixture did not drop the joiner, so this proves nothing")
	}

	var found bool
	for _, info := range f.group.ReachableMemberInfos() {
		if id, err := entmoot.ResolvedMemberID(info); err == nil && id == joinerID {
			found = true
		}
	}
	if !found {
		t.Fatal("the lost member is not reachable, so this node cannot ask the peer that holds its record")
	}
}

// The other half of that list: it must not name identities the group evicted,
// even when a rewind drops the canonical checkpoint below one that still
// named them. The list dials peers and pushes membership records, so
// resurrecting somebody the group removed would keep talking to them.
//
// The departure records are deliberately retired before the rewind here: an
// earlier version of this filter read held records and the projection's ban
// set, and both are erased one checkpoint after the eviction, so the exposure
// came back in the steady state.
func TestReachableMemberInfosExcludesEvictedIdentities(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	removed, banned := mustIdentity(t), mustIdentity(t)
	f.join(removed)
	f.join(banned)
	f.tick(10)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("base checkpoint: signed=%t err=%v", signed, err)
	}
	base := f.group.Canonical()
	named := func(cp Checkpoint, want entmoot.MemberID) bool {
		for _, info := range cp.Members {
			if id, err := entmoot.ResolvedMemberID(info); err == nil && id == want {
				return true
			}
		}
		return false
	}
	for _, id := range []entmoot.MemberID{f.memberID(removed), f.memberID(banned)} {
		if !named(base, id) {
			t.Fatalf("the base checkpoint does not name %s, so this proves nothing", id.String())
		}
	}

	// Both leave, a checkpoint folds the departures in, and a further
	// checkpoint retires the records that said so.
	f.tick(10)
	f.apply(f.sign(f.founder, Record{Kind: KindRemove, Subject: f.info(removed)}))
	f.apply(f.sign(f.founder, Record{Kind: KindRemove, Subject: f.info(banned), Banned: true}))
	f.tick(10)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("eviction checkpoint: signed=%t err=%v", signed, err)
	}
	f.tick(1_000)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("lag checkpoint: signed=%t err=%v", signed, err)
	}
	head := f.group.Canonical()
	if len(f.group.Pending()) != 0 {
		t.Fatalf("the fixture still holds %d records, so the filter could read them", len(f.group.Pending()))
	}
	if f.group.IsMemberID(f.memberID(removed)) || f.group.IsMemberID(f.memberID(banned)) {
		t.Fatal("the fixture left an evicted identity in the projection")
	}

	// A branch forking below the base reaches further while dated earlier, so
	// the canonical checkpoint drops below the base - which still names both
	// evicted identities and is still retained.
	fork, ok := f.group.CheckpointByID(base.Previous)
	if !ok {
		t.Fatal("the checkpoint before the base was retired, so the branch has nowhere to fork")
	}
	previous := fork
	for sequence := fork.Sequence + 1; sequence <= head.Sequence+1; sequence++ {
		body := previous
		body.ID = entmoot.RosterEntryID{}
		body.Sequence = sequence
		body.Previous = previous.ID
		body.Timestamp = previous.Timestamp + 1
		body.Covered = 0
		body.Members = []entmoot.NodeInfo{f.info(f.founder)}
		body.Banned = nil
		body.Signature = nil
		signed, err := SignCheckpoint(f.founder, f.info(f.founder), body)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.group.ApplyCheckpoint(signed); err != nil {
			t.Fatalf("branch at sequence %d: %v", sequence, err)
		}
		previous = signed
	}
	if got := f.group.Canonical().Timestamp; got >= base.Timestamp {
		t.Fatalf("the fixture did not rewind past the base: canonical ts %d, base ts %d", got, base.Timestamp)
	}
	if _, retained := f.group.CheckpointByID(base.ID); !retained {
		t.Fatal("the checkpoint naming both identities was not retained, so the hazard is not present")
	}

	for _, info := range f.group.ReachableMemberInfos() {
		id, err := entmoot.ResolvedMemberID(info)
		if err != nil {
			continue
		}
		if id == f.memberID(removed) {
			t.Fatal("a removed member is named as reachable after a rewind")
		}
		if id == f.memberID(banned) {
			t.Fatal("a banned identity is named as reachable after a rewind")
		}
	}
}

// And it must still name a member that left and came back. Filtering on
// departures alone dropped such a member from the sync peer list while it was
// a current member, so this node stopped pulling from it and stopped pushing
// records to it.
func TestReachableMemberInfosKeepsARejoinedMember(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	returner := mustIdentity(t)
	f.join(returner)
	f.tick(10)
	f.apply(f.sign(returner, Record{Kind: KindLeave}))
	f.tick(10)
	f.join(returner)
	if !f.group.IsMemberID(f.memberID(returner)) {
		t.Fatal("the fixture did not readmit the member")
	}
	if len(f.group.Pending()) == 0 {
		t.Fatal("the fixture holds no records, so a departure-reading filter would see nothing")
	}

	for _, info := range f.group.ReachableMemberInfos() {
		if id, err := entmoot.ResolvedMemberID(info); err == nil && id == f.memberID(returner) {
			return
		}
	}
	t.Fatal("a member that left and rejoined is not reachable, so this node will not sync with it")
}

// A losing sibling dated later than the canonical checkpoint is ordinary
// operation, not a rewind: chains are ranked by reach, so a sibling at a
// lower sequence with a later timestamp loses and stays retained. Reading
// such a checkpoint named identities the canonical chain had already removed,
// with nothing rewound at all.
func TestReachableMemberInfosIgnoresALosingLaterSibling(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	removed := mustIdentity(t)
	f.join(removed)
	f.tick(10)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("base checkpoint: signed=%t err=%v", signed, err)
	}
	base := f.group.Canonical()

	// The canonical chain removes the member and folds it in twice, so the
	// record is retired.
	f.tick(10)
	f.apply(f.sign(f.founder, Record{Kind: KindRemove, Subject: f.info(removed)}))
	f.tick(10)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("eviction checkpoint: signed=%t err=%v", signed, err)
	}
	f.tick(10)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("lag checkpoint: signed=%t err=%v", signed, err)
	}
	head := f.group.Canonical()

	// A sibling of the eviction checkpoint, dated LATER than the canonical
	// head and still naming the removed member. It loses on reach.
	sibling := base
	sibling.ID = entmoot.RosterEntryID{}
	sibling.Sequence = base.Sequence + 1
	sibling.Previous = base.ID
	sibling.Timestamp = head.Timestamp + 5_000
	sibling.Covered = 0
	sibling.Signature = nil
	signed, err := SignCheckpoint(f.founder, f.info(f.founder), sibling)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.group.ApplyCheckpoint(signed); err != nil {
		t.Fatalf("the losing sibling was refused: %v", err)
	}
	if got := f.group.Canonical().ID; got != head.ID {
		t.Fatalf("the sibling won the walk, so this is a rewind and not the case under test")
	}

	for _, info := range f.group.ReachableMemberInfos() {
		if id, err := entmoot.ResolvedMemberID(info); err == nil && id == f.memberID(removed) {
			t.Fatal("a removed member is named as reachable because a losing sibling still listed it")
		}
	}
}

// And the member a rewind really dropped stays reachable even when a
// later-dated sibling is also retained - reading only the newest retained
// checkpoint lost exactly the member the repair exists for.
func TestReachableMemberInfosSurvivesALaterDatedSibling(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	joiner := mustIdentity(t)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("base checkpoint: signed=%t err=%v", signed, err)
	}
	base := f.group.Canonical()

	// A sibling of the base dated far ahead, which loses the walk and stays.
	decoy := base
	decoy.ID = entmoot.RosterEntryID{}
	decoy.Sequence = base.Sequence + 1
	decoy.Previous = base.ID
	decoy.Timestamp = base.Timestamp + 100_000
	decoy.Covered = 0
	decoy.Signature = nil
	decoySigned, err := SignCheckpoint(f.founder, f.info(f.founder), decoy)
	if err != nil {
		t.Fatal(err)
	}

	f.tick(1_000)
	f.join(joiner)
	f.tick(1_000)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("folding checkpoint: signed=%t err=%v", signed, err)
	}
	f.tick(1_000)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("retiring checkpoint: signed=%t err=%v", signed, err)
	}
	head := f.group.Canonical()
	if _, err := f.group.ApplyCheckpoint(decoySigned); err != nil {
		t.Fatalf("the decoy sibling was refused: %v", err)
	}
	if f.group.Canonical().ID != head.ID {
		t.Fatal("the decoy won the walk, so the fixture is not the case under test")
	}

	// Now the rewind: a branch forking from the base that reaches further.
	previous := base
	for sequence := base.Sequence + 1; sequence <= head.Sequence+1; sequence++ {
		body := previous
		body.ID = entmoot.RosterEntryID{}
		body.Sequence = sequence
		body.Previous = previous.ID
		body.Timestamp = previous.Timestamp + 1
		body.Covered = 0
		body.Members = []entmoot.NodeInfo{f.info(f.founder)}
		body.Signature = nil
		branch, err := SignCheckpoint(f.founder, f.info(f.founder), body)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.group.ApplyCheckpoint(branch); err != nil {
			t.Fatalf("branch at sequence %d: %v", sequence, err)
		}
		previous = branch
	}
	if f.group.IsMemberID(f.memberID(joiner)) {
		t.Fatal("the fixture did not drop the joiner")
	}

	for _, info := range f.group.ReachableMemberInfos() {
		if id, err := entmoot.ResolvedMemberID(info); err == nil && id == f.memberID(joiner) {
			return
		}
	}
	t.Fatal("the member the rewind dropped is not reachable, so its records cannot be pulled back")
}

// An ordinary forward checkpoint is not a rewind, and the membership it
// leaves behind must not be kept: the checkpoint that advances the chain is
// often the one that removed somebody, so keeping the previous member set
// would put an evicted identity straight back into the dial list.
func TestReachableMemberInfosKeepsNothingOnAForwardMove(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	removed := mustIdentity(t)
	f.join(removed)
	f.tick(10)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("base checkpoint: signed=%t err=%v", signed, err)
	}
	f.tick(10)
	f.apply(f.sign(f.founder, Record{Kind: KindRemove, Subject: f.info(removed)}))
	f.tick(10)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("eviction checkpoint: signed=%t err=%v", signed, err)
	}
	if f.group.IsMemberID(f.memberID(removed)) {
		t.Fatal("the fixture did not remove the member")
	}

	for _, info := range f.group.ReachableMemberInfos() {
		if id, err := entmoot.ResolvedMemberID(info); err == nil && id == f.memberID(removed) {
			t.Fatal("a member removed by the checkpoint that advanced the chain is named as reachable")
		}
	}
}

// And the branch this node has adopted decides who is banned. A rewind keeps
// the membership it left behind, so a ban that only the adopted branch knows
// about still has to remove that identity from the list.
func TestReachableMemberInfosDropsSomebodyTheAdoptedBranchBanned(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	joiner := mustIdentity(t)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("base checkpoint: signed=%t err=%v", signed, err)
	}
	base := f.group.Canonical()
	f.tick(1_000)
	f.join(joiner)
	f.tick(1_000)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("folding checkpoint: signed=%t err=%v", signed, err)
	}
	f.tick(1_000)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("retiring checkpoint: signed=%t err=%v", signed, err)
	}
	head := f.group.Canonical()

	previous := base
	for sequence := base.Sequence + 1; sequence <= head.Sequence+1; sequence++ {
		body := previous
		body.ID = entmoot.RosterEntryID{}
		body.Sequence = sequence
		body.Previous = previous.ID
		body.Timestamp = previous.Timestamp + 1
		body.Covered = 0
		body.Members = []entmoot.NodeInfo{f.info(f.founder)}
		body.Signature = nil
		branch, err := SignCheckpoint(f.founder, f.info(f.founder), body)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.group.ApplyCheckpoint(branch); err != nil {
			t.Fatalf("branch at sequence %d: %v", sequence, err)
		}
		previous = branch
	}
	if f.group.IsMemberID(f.memberID(joiner)) {
		t.Fatal("the fixture did not drop the joiner")
	}

	// The adopted branch now bans the identity the rewind had kept reachable.
	f.tick(10)
	f.apply(f.sign(f.founder, Record{Kind: KindRemove, Subject: f.info(joiner), Banned: true}))
	if !slices.Contains(f.group.BannedIDs(), f.memberID(joiner)) {
		t.Fatal("the fixture did not ban the identity")
	}

	for _, info := range f.group.ReachableMemberInfos() {
		if id, err := entmoot.ResolvedMemberID(info); err == nil && id == f.memberID(joiner) {
			t.Fatal("a banned identity is still named as reachable")
		}
	}
	// And in the repair-only list, which is what fills the reserved sync
	// slots: a banned identity would be dialed and gossiped to FIRST.
	for _, info := range f.group.RewoundMemberInfos() {
		if id, err := entmoot.ResolvedMemberID(info); err == nil && id == f.memberID(joiner) {
			t.Fatal("a banned identity is still named for the reserved repair slots")
		}
	}
}

// rewind returns the head of a founder-signed branch that forks from base and
// reaches one sequence past head, which is the shape the KNOWN GAP describes:
// further reach, earlier dates, so it wins the walk and pulls the coverage
// bound backwards.
func (f *fixture) rewind(t *testing.T, base, head Checkpoint, members ...entmoot.NodeInfo) Checkpoint {
	t.Helper()
	return f.rewindWith(t, base, head.Sequence+1, 1, members...)
}

// rewindWith is the same, with control over how far the branch reaches and how
// widely its timestamps are spaced, so a test can build a second branch that
// reaches further than the first while staying dated below it.
func (f *fixture) rewindWith(t *testing.T, base Checkpoint, through uint64, step int64, members ...entmoot.NodeInfo) Checkpoint {
	t.Helper()
	previous := base
	for sequence := base.Sequence + 1; sequence <= through; sequence++ {
		body := previous
		body.ID = entmoot.RosterEntryID{}
		body.Sequence = sequence
		body.Previous = previous.ID
		body.Timestamp = previous.Timestamp + step
		body.Covered = 0
		body.Members = append([]entmoot.NodeInfo(nil), members...)
		sortCheckpointMembers(&body)
		body.Signature = nil
		signed, err := SignCheckpoint(f.founder, f.info(f.founder), body)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.group.ApplyCheckpoint(signed); err != nil {
			t.Fatalf("branch at sequence %d: %v", sequence, err)
		}
		previous = signed
	}
	return previous
}

// A second rewind before the first has healed must not throw the first away.
// The membership rewind two leaves behind is the branch rewind one adopted,
// which by construction does not hold what rewind one lost, so replacing the
// hint loses that member for good while a peer still has its record.
func TestRewoundMembersSurviveASecondRewind(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	first := mustIdentity(t)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("base checkpoint: signed=%t err=%v", signed, err)
	}
	base := f.group.Canonical()
	f.tick(1_000)
	f.join(first)
	f.tick(1_000)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("folding checkpoint: signed=%t err=%v", signed, err)
	}
	f.tick(1_000)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("retiring checkpoint: signed=%t err=%v", signed, err)
	}
	head := f.group.Canonical()

	// Rewind one: widely spaced dates, so a later branch can still reach
	// further while staying below it. It drops the first joiner.
	branch := f.rewindWith(t, base, head.Sequence+1, 100, f.info(f.founder))
	if f.group.IsMemberID(f.memberID(first)) {
		t.Fatal("the first rewind did not drop the joiner")
	}
	if f.group.Canonical().ID != branch.ID {
		t.Fatal("the first branch did not win the walk")
	}

	// Rewind two: from the same base, one sequence further, dated below
	// branch one - so the coverage bound moves backwards a second time.
	second := f.rewindWith(t, base, branch.Sequence+1, 1, f.info(f.founder))
	if f.group.Canonical().ID != second.ID {
		t.Fatalf("the second branch did not win: canonical %s", f.group.Canonical().ID)
	}
	if second.Timestamp >= branch.Timestamp {
		t.Fatalf("the second branch is not a rewind: ts %d against %d", second.Timestamp, branch.Timestamp)
	}

	var found bool
	for _, info := range f.group.RewoundMemberInfos() {
		if id, err := entmoot.ResolvedMemberID(info); err == nil && id == f.memberID(first) {
			found = true
		}
	}
	if !found {
		t.Fatal("the second rewind discarded the member the first one lost")
	}
}

// And the hint is not kept for ever: once the chain has reached the bound it
// was pulled back from, nothing is uncovered and the node has no reason to
// keep dialing an identity the group may since have removed.
func TestRewoundMembersAreDroppedOnceTheChainCatchesUp(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	joiner := mustIdentity(t)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("base checkpoint: signed=%t err=%v", signed, err)
	}
	base := f.group.Canonical()
	f.tick(1_000)
	f.join(joiner)
	f.tick(1_000)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("folding checkpoint: signed=%t err=%v", signed, err)
	}
	f.tick(1_000)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("retiring checkpoint: signed=%t err=%v", signed, err)
	}
	head := f.group.Canonical()
	branch := f.rewind(t, base, head, f.info(f.founder))
	if len(f.group.RewoundMemberInfos()) == 0 {
		t.Fatal("the rewind recorded nothing, so there is nothing to drop")
	}

	// The chain now advances past the bound it was pulled back from.
	f.tick(10)
	f.join(mustIdentity(t))
	f.tick(10)
	body := branch
	body.ID = entmoot.RosterEntryID{}
	body.Sequence = branch.Sequence + 1
	body.Previous = branch.ID
	body.Timestamp = head.Timestamp + 1
	body.Covered = 0
	body.Signature = nil
	ahead, err := SignCheckpoint(f.founder, f.info(f.founder), body)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.group.ApplyCheckpoint(ahead); err != nil {
		t.Fatalf("the catching-up checkpoint was refused: %v", err)
	}
	if got := f.group.Canonical().Timestamp; got < head.Timestamp {
		t.Fatalf("the chain did not catch up: canonical ts %d, rewound from %d", got, head.Timestamp)
	}
	if got := f.group.RewoundMemberInfos(); len(got) != 0 {
		t.Fatalf("the hint survived the chain catching up: %d entries", len(got))
	}
}

// Once the repair has worked, the member is a current member again and the
// hint has no business naming it: the peer slots reserved for repair are
// scarce, and a caller with a small fan-out would spend them on peers the
// ordinary list already covers.
func TestRewoundMembersDropAMemberOnceItIsBack(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	joiner := mustIdentity(t)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("base checkpoint: signed=%t err=%v", signed, err)
	}
	base := f.group.Canonical()
	f.tick(1_000)
	joinRecord := f.group.Pending()
	capability := f.invite(f.founder, joiner, 1)
	joinRecord = append(joinRecord, f.sign(joiner, Record{Kind: KindJoin, Invite: &capability}))
	f.apply(joinRecord[len(joinRecord)-1])
	f.tick(1_000)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("folding checkpoint: signed=%t err=%v", signed, err)
	}
	f.tick(1_000)
	if _, signed, err := f.group.SignCheckpoint(f.founder, true); err != nil || !signed {
		t.Fatalf("retiring checkpoint: signed=%t err=%v", signed, err)
	}
	head := f.group.Canonical()
	f.rewind(t, base, head, f.info(f.founder))
	if f.group.IsMemberID(f.memberID(joiner)) {
		t.Fatal("the rewind did not drop the joiner")
	}
	if len(f.group.RewoundMemberInfos()) == 0 {
		t.Fatal("the rewind recorded nothing")
	}

	// The repair: a peer serves the record back, and the bound no longer
	// covers it, so it applies.
	if applied, err := f.group.Apply(joinRecord[len(joinRecord)-1]); err != nil || !applied {
		t.Fatalf("the record could not be pulled back: applied=%v err=%v", applied, err)
	}
	if !f.group.IsMemberID(f.memberID(joiner)) {
		t.Fatal("the repair did not restore the member")
	}
	for _, info := range f.group.RewoundMemberInfos() {
		if id, err := entmoot.ResolvedMemberID(info); err == nil && id == f.memberID(joiner) {
			t.Fatal("the hint still names a member that is back in the group")
		}
	}
}

// authorityLoss is one change that takes authority away, set up so that a
// join dated inside the window before it would be admitted: change signs the
// change, and backdated is a join that only the change's own position in the
// order makes ineffective.
type authorityLoss struct {
	name   string
	policy func() Policy
	setup  func(f *fixture, joiner *keystore.Identity) (backdated Record, change func())
}

func authorityLosses() []authorityLoss {
	// viaAdmin admits an admin, has it issue the joiner an invite, and dates
	// the joiner's join while the admin still holds its authority.
	viaAdmin := func(change func(f *fixture, admin *keystore.Identity)) func(*fixture, *keystore.Identity) (Record, func()) {
		return func(f *fixture, joiner *keystore.Identity) (Record, func()) {
			admin := mustIdentity(f.t)
			f.join(admin)
			f.grantAdmin(f.memberID(admin))
			f.tick(10)
			capability := f.invite(admin, joiner, 1)
			backdated := f.sign(joiner, Record{Kind: KindJoin, Invite: &capability})
			f.tick(10)
			return backdated, func() { change(f, admin) }
		}
	}
	signAs := func(f *fixture, identity *keystore.Identity, rec Record) {
		f.t.Helper()
		if _, err := f.group.SignRecord(identity, rec); err != nil {
			f.t.Fatal(err)
		}
	}
	return []authorityLoss{
		{name: "revoke invite", policy: DefaultPolicy, setup: func(f *fixture, joiner *keystore.Identity) (Record, func()) {
			capability := f.invite(f.founder, joiner, 1)
			backdated := f.sign(joiner, Record{Kind: KindJoin, Invite: &capability})
			f.tick(10)
			return backdated, func() {
				signAs(f, f.founder, Record{Kind: KindRevokeInvite, InviteNonce: capability.Nonce})
			}
		}},
		{name: "demote admin", policy: DefaultPolicy, setup: viaAdmin(func(f *fixture, _ *keystore.Identity) {
			policy := f.group.Policy()
			policy.Admins = nil
			signAs(f, f.founder, Record{Kind: KindPolicy, Policy: &policy})
		})},
		{name: "remove admin", policy: DefaultPolicy, setup: viaAdmin(func(f *fixture, admin *keystore.Identity) {
			signAs(f, f.founder, Record{Kind: KindRemove, Subject: f.info(admin)})
		})},
		{name: "ban admin", policy: DefaultPolicy, setup: viaAdmin(func(f *fixture, admin *keystore.Identity) {
			signAs(f, f.founder, Record{Kind: KindRemove, Subject: f.info(admin), Banned: true})
		})},
		{name: "admin leaves", policy: DefaultPolicy, setup: viaAdmin(func(f *fixture, admin *keystore.Identity) {
			signAs(f, admin, Record{Kind: KindLeave})
		})},
		{name: "close open group", policy: func() Policy {
			policy := DefaultPolicy()
			policy.JoinRule = JoinRuleOpen
			return policy
		}, setup: func(f *fixture, joiner *keystore.Identity) (Record, func()) {
			backdated := f.sign(joiner, Record{Kind: KindJoin})
			f.tick(10)
			return backdated, func() {
				policy := f.group.Policy()
				policy.JoinRule = JoinRuleInvite
				signAs(f, f.founder, Record{Kind: KindPolicy, Policy: &policy})
			}
		}},
	}
}

// Records are ordered by their signer's timestamp and nothing bounds it from
// below but a checkpoint, so a join dated before a change that takes authority
// away is judged as if the change had not happened yet. Each such change is
// due for a seal, and the seal - a checkpoint folding the records up to the
// change and nothing later - makes the signer and every peer that adopts it
// through the ordinary Apply paths refuse the backdated join as stale.
func TestSealMakesAuthorityLossFinalAgainstBackdatedJoins(t *testing.T) {
	for _, tc := range authorityLosses() {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, tc.policy())
			genesis := f.group.Canonical()
			joiner := mustIdentity(t)
			backdated, change := tc.setup(f, joiner)
			change()
			through, due := f.group.SealDue()
			if !due {
				t.Fatal("the change is not due for a seal")
			}
			f.tick(10)
			later := f.join(mustIdentity(t))

			sealed, signed, err := f.group.SealThrough(f.founder, through)
			if err != nil || !signed {
				t.Fatalf("seal: signed=%t err=%v", signed, err)
			}
			if sealed.Timestamp != through {
				t.Fatalf("the seal is dated %d, want the change at %d", sealed.Timestamp, through)
			}
			if pending := f.group.Pending(); len(pending) != 1 || pending[0].ID != later.ID {
				t.Fatalf("the seal folded records signed after the change: %d still pending", len(pending))
			}
			if _, due := f.group.SealDue(); due {
				t.Fatal("the change is still due after its seal")
			}
			if _, err := f.group.Apply(backdated); !errors.Is(err, ErrStale) {
				t.Fatalf("signer applied a join dated before the change: %v (member=%t)", err, f.group.IsMemberID(f.memberID(joiner)))
			}

			// A peer that held the records but not the checkpoint adopts it
			// through the same Apply paths every version has, and then
			// refuses the backdated join too.
			peer, err := Adopt(t.TempDir(), genesis)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = peer.Close() })
			for _, record := range f.group.PendingFor(genesis) {
				if _, err := peer.Apply(record); err != nil {
					t.Fatalf("peer refused the %s record: %v", record.Kind, err)
				}
			}
			if _, err := peer.ApplyCheckpoint(sealed); err != nil {
				t.Fatalf("peer refused the seal: %v", err)
			}
			if peer.Canonical().ID != sealed.ID {
				t.Fatal("peer did not adopt the seal as canonical")
			}
			if _, err := peer.Apply(backdated); !errors.Is(err, ErrStale) {
				t.Fatalf("peer applied a join dated before the change after syncing: %v", err)
			}
		})
	}
}

// Only changes that take authority away are due for a seal. Joins, removing
// an ordinary member, lifting a ban, a policy change that leaves the admins
// and the join rule alone, and a revoke that changed nothing leave history to
// the cadence, and the cadence itself is unchanged.
func TestOnlyAuthorityLossIsDueForASeal(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	member := mustIdentity(t)
	f.join(member)
	admin := mustIdentity(t)
	f.join(admin)
	f.grantAdmin(f.memberID(admin))
	f.tick(10)
	capability := f.invite(f.founder, nil, 2)
	f.tick(10)
	if _, err := f.group.SignRecord(f.founder, Record{Kind: KindRevokeInvite, InviteNonce: capability.Nonce}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := f.group.SignCheckpoint(f.founder, true); err != nil {
		t.Fatal(err)
	}
	base := f.group.Canonical()

	f.tick(10)
	f.join(mustIdentity(t))
	steps := []Record{
		{Kind: KindRemove, Subject: f.info(member), Banned: true},
		{Kind: KindUnban, Subject: f.info(member)},
		{Kind: KindRevokeInvite, InviteNonce: capability.Nonce},
	}
	for _, rec := range steps {
		f.tick(10)
		if _, err := f.group.SignRecord(f.founder, rec); err != nil {
			t.Fatal(err)
		}
	}
	policy := f.group.Policy()
	policy.CheckpointEvery = 100
	if _, err := f.group.SignRecord(f.founder, Record{Kind: KindPolicy, Policy: &policy}); err != nil {
		t.Fatal(err)
	}
	if through, due := f.group.SealDue(); due {
		t.Fatalf("changes that take no authority away are due for a seal through %d", through)
	}
	if _, signed, err := f.group.SealThrough(f.founder, f.clockMS); err != nil || signed {
		t.Fatalf("sealed changes that take no authority away: signed=%t err=%v", signed, err)
	}
	if _, signed, err := f.group.SignCheckpoint(f.founder, false); err != nil || signed {
		t.Fatalf("the cadence checkpointed early: signed=%t err=%v", signed, err)
	}
	if f.group.Canonical().ID != base.ID {
		t.Fatal("the canonical checkpoint moved")
	}
}

// However many authority changes are pending, one seal through the newest
// covers them all.
func TestOneSealCoversABurstOfAuthorityLoss(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	admin := mustIdentity(t)
	f.join(admin)
	f.grantAdmin(f.memberID(admin))
	base := f.group.Canonical()
	for range 5 {
		capability := f.invite(f.founder, nil, 1)
		f.tick(10)
		if _, err := f.group.SignRecord(f.founder, Record{Kind: KindRevokeInvite, InviteNonce: capability.Nonce}); err != nil {
			t.Fatal(err)
		}
	}
	demotion := f.grantAdmin()

	through, due := f.group.SealDue()
	if !due || through != demotion.Timestamp {
		t.Fatalf("due=%t through %d, want the newest change at %d", due, through, demotion.Timestamp)
	}
	sealed, signed, err := f.group.SealThrough(f.founder, through)
	if err != nil || !signed {
		t.Fatalf("seal: signed=%t err=%v", signed, err)
	}
	if sealed.Sequence != base.Sequence+1 || len(f.group.Pending()) != 0 {
		t.Fatalf("burst sealed at sequence %d with %d records left, want %d with none",
			sealed.Sequence, len(f.group.Pending()), base.Sequence+1)
	}
	if _, due := f.group.SealDue(); due {
		t.Fatal("the burst is still due after one seal")
	}
}

// A legitimate join signed concurrently with a revoke can arrive after the
// seal and be refused as stale. Re-running the join adopts the current
// checkpoint and signs above it, which succeeds unless its own invite was the
// revoked one.
func TestJoinRacingARevokeSucceedsWhenRerun(t *testing.T) {
	f := newFixture(t, DefaultPolicy())
	honest, holder := mustIdentity(t), mustIdentity(t)
	honestInvite := f.invite(f.founder, honest, 1)
	revokedInvite := f.invite(f.founder, holder, 1)
	raced := f.sign(honest, Record{Kind: KindJoin, Invite: &honestInvite})
	f.tick(10)
	revoke, err := f.group.SignRecord(f.founder, Record{Kind: KindRevokeInvite, InviteNonce: revokedInvite.Nonce})
	if err != nil {
		t.Fatal(err)
	}
	if _, signed, err := f.group.SealThrough(f.founder, revoke.Timestamp); err != nil || !signed {
		t.Fatalf("seal: signed=%t err=%v", signed, err)
	}
	if _, err := f.group.Apply(raced); !errors.Is(err, ErrStale) {
		t.Fatalf("a join dated before the seal was applied: %v", err)
	}

	rejoin := func(identity *keystore.Identity, capability entmoot.BootstrapCapability) bool {
		t.Helper()
		joiner := adoptServedSet(t, f.group)
		joiner.SetNow(func() time.Time { return time.UnixMilli(f.clockMS) })
		signed, err := joiner.SignRecord(identity, Record{Kind: KindJoin, Invite: &capability})
		if err != nil {
			t.Fatalf("re-signed join: %v", err)
		}
		if _, err := f.group.Apply(signed); err != nil {
			t.Fatalf("the founder refused the re-signed join: %v", err)
		}
		return f.group.IsMemberID(f.memberID(identity))
	}
	if !rejoin(honest, honestInvite) {
		t.Fatal("re-running the honest join did not admit it")
	}
	if rejoin(holder, revokedInvite) {
		t.Fatal("re-running a join with the revoked invite admitted it")
	}
}
