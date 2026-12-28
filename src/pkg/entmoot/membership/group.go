package membership

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"
	"time"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/keystore"
)

// IsRefusal reports whether the group refused a checkpoint or record because of
// what it says. Any other error means this node could not store it.
func IsRefusal(err error) bool {
	return errors.Is(err, entmoot.ErrRosterReject) || errors.Is(err, entmoot.ErrSigInvalid)
}

// Errors a caller distinguishes. All wrap entmoot.ErrRosterReject so existing
// callers that test for a rejected membership change keep working.
var (
	// ErrStale means the record predates the current checkpoint, which already
	// accounts for it. Applying it again could resurrect a discarded change.
	ErrStale = fmt.Errorf("%w: record predates the current checkpoint", entmoot.ErrRosterReject)
	// ErrUnknownPrevious means a checkpoint chains onto one this node does not
	// hold, so its signer's authority cannot be checked yet.
	ErrUnknownPrevious = fmt.Errorf("%w: checkpoint names an unknown previous checkpoint", entmoot.ErrRosterReject)
	// ErrNotAuthorised means the signer may not author what it signed.
	ErrNotAuthorised = fmt.Errorf("%w: signer is not authorised", entmoot.ErrRosterReject)
	// ErrFounderRecordDropped means a checkpoint the founder did not sign
	// leaves out the effect of a founder-signed record this node holds in its
	// window, such as the signer's own demotion or removal.
	ErrFounderRecordDropped = fmt.Errorf("%w: checkpoint drops a founder record", entmoot.ErrRosterReject)
	// ErrLegacyOnly means the group exists only as a linear roster chain and
	// awaits its first checkpoint.
	ErrLegacyOnly = errors.New("membership: group has no checkpoint yet")
	// ErrExists means a store is already present where one was to be created.
	ErrExists = errors.New("membership: group store already exists")
	// ErrNoStore means the group has no committed membership store (and no
	// legacy roster either: that is ErrLegacyOnly).
	ErrNoStore = errors.New("membership: group has no membership store")
)

// Group is a group's membership: the checkpoints and records this node holds,
// and the state they project to. Reads are cheap; every mutation re-projects,
// which keeps one definition of the state rather than an incrementally
// maintained copy that could drift from the records.
type Group struct {
	mu          sync.RWMutex
	groupID     entmoot.GroupID
	dir         string
	db          *sql.DB
	lease       *writerLease
	checkpoints map[entmoot.RosterEntryID]Checkpoint
	canonicalID entmoot.RosterEntryID
	// unsettled is whether the last choice of the canonical checkpoint could
	// not be stored (see Settle).
	unsettled bool
	records   map[entmoot.RosterEntryID]Record
	// history holds the records checkpoints have retired. Nothing projects
	// or serves them: they exist so MemberAt can still place a member inside
	// a window a checkpoint closed, which is what verifying a departed
	// member's old messages needs.
	history map[entmoot.RosterEntryID]Record
	// retired lists history sorted by time (see retireLocked).
	retired []retiredRecord
	// windows holds the signed windows, by the checkpoint that ends each.
	windows map[entmoot.RosterEntryID]SignedWindow
	// verified is what Open found, until ClaimWriter saves it: a command that
	// only reads leaves the store alone.
	verified  *verifiedRows
	state     State
	effective int
	// rewoundMembers is the membership of the canonical checkpoint this node
	// last moved BACKWARDS from, kept so the records that membership rests on
	// can be pulled back from the peers that hold them. It is a local hint
	// about who to talk to, not group state: nothing is decided from it, and
	// it is deliberately not persisted, because a rewind that happened in a
	// previous process has already had its chance to heal.
	rewoundMembers map[entmoot.MemberID]entmoot.NodeInfo
	// rewoundFrom is the highest coverage bound this node has moved back
	// from, so the hint above can be dropped once the chain reaches it again.
	rewoundFrom int64
	legacy      *LegacyChain
	now         func() time.Time
	// removalAppliedAt is when, by this node's clock, it applied each removal
	// record it has applied since it opened the group, and departedAt when
	// each member last went out of its projected membership. Together they
	// say when this node learned of a removal (see Removal.SeenAt). Neither
	// is persisted: a group opened afresh knows neither for what it loaded.
	removalAppliedAt map[entmoot.RosterEntryID]int64
	departedAt       map[entmoot.MemberID]int64
	// applied counts every change to the records and checkpoints held, so a
	// RemovedAt answer worked out from them can be kept until the next one.
	applied uint64
	// endingsMu guards endingsCache, the projection RemovedAt last made; it
	// is separate from mu because that work runs outside the group's lock.
	endingsMu    sync.Mutex
	endingsCache endingsCache
	// noticed is every member that went out of the projected membership or
	// was named by a removal this node applied, since TakeNoticed last
	// handed them out; noticeAll asks for every member instead, which holds
	// from opening the group and whenever the canonical checkpoint moves.
	noticed   map[entmoot.MemberID]struct{}
	noticeAll bool
	logger    *slog.Logger
	// onChanged, if set, is called after the group stored a change (see
	// SetChangeHook).
	onChanged func()
	closeOnce sync.Once
}

// Open loads a group's membership store. A group with no store returns
// ErrNoStore, and one that still has only the linear roster chain returns
// ErrLegacyOnly, so the caller can wait for its first checkpoint instead of
// inventing one. Any other error means the store could not be read.
func Open(root string, groupID entmoot.GroupID) (*Group, error) {
	dir, err := groupDir(root, groupID)
	if err != nil {
		return nil, err
	}
	path := filepath.Join(dir, storeFileName)
	committed, err := storeCommitted(path, groupID)
	if err != nil {
		return nil, err
	}
	if !committed {
		if LegacyExists(root, groupID) {
			return nil, fmt.Errorf("%w: group %s", ErrLegacyOnly, groupID.String())
		}
		return nil, fmt.Errorf("%w: group %s", ErrNoStore, groupID.String())
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("membership: mkdir %q: %w", dir, err)
	}
	db, err := openStoreDB(path)
	if err != nil {
		return nil, err
	}
	group, err := newGroup(dir, groupID, db)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return group, nil
}

// Create writes a group's first checkpoint, signed by its founder.
func Create(root string, founder *keystore.Identity, founderInfo entmoot.NodeInfo, groupID entmoot.GroupID, policy Policy, nowMS int64) (*Group, error) {
	if founder == nil {
		return nil, errors.New("membership: founder identity is required")
	}
	if err := entmoot.ValidateOperationalMemberInfo(founderInfo); err != nil {
		return nil, fmt.Errorf("membership: invalid founder: %w", err)
	}
	if policy.CheckpointEvery == 0 {
		policy.CheckpointEvery = DefaultCheckpointEvery
	}
	if policy.JoinRule == "" {
		policy.JoinRule = JoinRuleInvite
	}
	policy.Admins = SortAdmins(policy.Admins)
	if err := ValidatePolicy(policy); err != nil {
		return nil, err
	}
	cp := Checkpoint{
		Version:   Version,
		GroupID:   groupID,
		Sequence:  0,
		Founder:   founderInfo,
		Members:   []entmoot.NodeInfo{founderInfo},
		Policy:    policy,
		Timestamp: nowMS,
	}
	signed, err := SignCheckpoint(founder, founderInfo, cp)
	if err != nil {
		return nil, err
	}
	return Adopt(root, signed)
}

// Adopt installs a founder checkpoint for a locally created or converted group.
// A conversion claim must match the legacy roster held on this node.
func Adopt(root string, cp Checkpoint) (*Group, error) {
	return adopt(root, cp, false)
}

// AdoptForJoin installs an invite-verified founder checkpoint on a fresh node.
// Its LegacyHead describes the founder's conversion, not a local roster this
// newcomer must possess. It grants no authority to verify legacy messages.
// Callers must bind the checkpoint's founder and group to the verified invite.
// Existing local legacy artifacts require the conversion path, never this one.
func AdoptForJoin(root string, cp Checkpoint) (*Group, error) {
	return adopt(root, cp, true)
}

func adopt(root string, cp Checkpoint, joining bool) (*Group, error) {
	if err := VerifyCheckpoint(cp); err != nil {
		return nil, err
	}
	// A node with no group state can check exactly one thing: the founder's
	// signature, whose key the invite pins. Adopting an admin-signed
	// checkpoint would mean trusting that checkpoint's own claim about who the
	// admins are, which its signer wrote.
	//
	// The sequence is deliberately unconstrained: a group that has retired its
	// early checkpoints has no sequence zero to offer, and requiring one made
	// such a group unjoinable.
	signer, signerErr := entmoot.ResolvedMemberID(cp.Signer)
	founder, founderErr := entmoot.ResolvedMemberID(cp.Founder)
	if signerErr != nil || founderErr != nil || signer != founder ||
		!bytes.Equal(cp.Signer.EntmootPubKey, cp.Founder.EntmootPubKey) {
		return nil, fmt.Errorf("%w: a starting checkpoint must be signed by the group's founder", ErrNotAuthorised)
	}
	dir, err := groupDir(root, cp.GroupID)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("membership: mkdir %q: %w", dir, err)
	}
	// Creating a store is a write, so it takes the group's writer lease like
	// every other write. Without it the Exists check below and the insert that
	// follows are two steps a second creator can slip between, leaving two
	// roots in one store and a canonical choice that depends on map order.
	lease := &writerLease{path: filepath.Join(dir, lockFileName)}
	if err := lease.claim(); err != nil {
		return nil, err
	}
	defer func() {
		_ = lease.close()
	}()
	if joining {
		for _, name := range []string{legacyDBName, legacyJSONLName} {
			if _, err := os.Stat(filepath.Join(dir, name)); !errors.Is(err, os.ErrNotExist) {
				if err != nil {
					return nil, fmt.Errorf("membership: inspect local legacy store: %w", err)
				}
				return nil, fmt.Errorf("%w: joining cannot replace a local legacy store", ErrNotAuthorised)
			}
		}
	}
	if Exists(root, cp.GroupID) {
		return nil, fmt.Errorf("%w: group %s", ErrExists, cp.GroupID.String())
	}
	db, err := openStoreDB(filepath.Join(dir, storeFileName))
	if err != nil {
		return nil, err
	}
	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("membership: begin adopt: %w", err)
	}
	if err := insertCheckpointTx(ctx, tx, cp, true); err != nil {
		_ = tx.Rollback()
		_ = db.Close()
		return nil, err
	}
	if err := setCanonicalTx(ctx, tx, cp.GroupID, cp.ID); err != nil {
		_ = tx.Rollback()
		_ = db.Close()
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("membership: commit adopt: %w", err)
	}
	group, err := newGroup(dir, cp.GroupID, db)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	if !joining {
		group.mu.RLock()
		legacyErr := group.verifyLegacyAnchorLocked(cp)
		group.mu.RUnlock()
		if legacyErr != nil {
			// The checkpoint is already committed, so closing alone would
			// leave a store that Exists and Open treat as this group's,
			// canonical on a checkpoint just refused. Remove it while this
			// call still holds the writer lease.
			_ = group.Close()
			if err := removeStoreFiles(dir); err != nil {
				return nil, errors.Join(legacyErr, err)
			}
			return nil, legacyErr
		}
	}
	return group, nil
}

func newGroup(dir string, groupID entmoot.GroupID, db *sql.DB) (*Group, error) {
	stored, err := loadStore(context.Background(), db, groupID)
	if err != nil {
		return nil, err
	}
	if !stored.present {
		return nil, fmt.Errorf("membership: group %s has no membership store", groupID.String())
	}
	g := &Group{
		groupID:     groupID,
		dir:         dir,
		db:          db,
		lease:       &writerLease{path: filepath.Join(dir, lockFileName)},
		checkpoints: make(map[entmoot.RosterEntryID]Checkpoint, len(stored.checkpoints)),
		canonicalID: stored.canonicalID,
		records:     make(map[entmoot.RosterEntryID]Record, len(stored.records)),
		history:     make(map[entmoot.RosterEntryID]Record, len(stored.history)),
		windows:     make(map[entmoot.RosterEntryID]SignedWindow, len(stored.windows)),
		now:         time.Now,
		logger:      slog.Default(),
		noticeAll:   true,
	}
	for _, cp := range stored.checkpoints {
		g.retainLocked(cp)
	}
	if _, ok := g.checkpoints[g.canonicalID]; !ok {
		return nil, errors.New("membership: stored canonical checkpoint is missing")
	}
	for _, rec := range stored.records {
		g.records[rec.ID] = rec
	}
	g.retireLocked(stored.history)
	for _, window := range stored.windows {
		// Dropped when it does not verify, or when the checkpoints it lies
		// between are gone; it can be asked for again.
		if _, _, ok := g.windowBoundsLocked(window.closing); !ok {
			continue
		}
		if err := stored.verified.check("window "+string(window.closing[:]), window.raw, func() error {
			return g.verifyWindowLocked(window.closing, window.window)
		}); err == nil {
			g.windows[window.closing] = window.window
		}
	}
	g.verified = stored.verified
	// A legacy chain may still be present for verifying messages that cite it.
	if legacy, err := LoadLegacyChain(filepath.Dir(filepath.Dir(dir)), groupID); err == nil {
		g.legacy = legacy
	}
	g.reproject()
	return g, nil
}

// SetNow replaces the clock, for tests.
func (g *Group) SetNow(now func() time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if now != nil {
		g.now = now
	}
}

// SetLogger replaces the logger.
func (g *Group) SetLogger(logger *slog.Logger) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if logger != nil {
		g.logger = logger
	}
}

// SetChangeHook sets a function called whenever a method of the group stored a
// record, a checkpoint or a move to one, once the group's lock is released and
// before that method returns. It says only that the group may have changed - not
// what changed, or why - so a caller acting on it must look at the group as it
// is then (see RemovedAt), which gives the same answer whatever order the
// records arrived in. The hook runs on whatever goroutine applied the record;
// that caller may hold locks of its own, so it must not block or take them.
func (g *Group) SetChangeHook(hook func()) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.onChanged = hook
}

func (g *Group) changed() {
	g.mu.RLock()
	hook := g.onChanged
	g.mu.RUnlock()
	if hook != nil {
		hook()
	}
}

// Removal is when, and by which signed entry, a member's latest membership
// was ended by a removal or ban (see RemovedAt).
type Removal struct {
	// At is the removal record's timestamp or, for a removal this node only
	// knows from a checkpoint, that checkpoint's.
	At int64
	// Entry is the removal record's id, or that checkpoint's: what ended the
	// membership, so a caller can tell one removal from another.
	Entry entmoot.RosterEntryID
	// SeenAt is when this node learned of the removal, by its own clock: the
	// later of applying the removal record and the member going out of the
	// projected membership - the apply that made the removal take effect,
	// which may be a later grant or a checkpoint. Zero when this node has not
	// seen either happen since it opened the group.
	SeenAt int64
}

// RemovedAt reports, for each of ids that is not a member now and whose
// latest membership a removal or ban ended, that removal. A member that was
// never in the group, that left or rekeyed, or that has been readmitted since
// is left out. A nil ids asks about every member this node knows of that is
// not a member now.
//
// What ended a membership is read from the records the canonical checkpoint
// does not cover, projected in their own order, so the answer does not depend
// on the order they arrived in. A membership that ended inside a checkpoint,
// whose records this node does not project, falls back to the checkpoints: a
// member listed by one checkpoint on the canonical chain - or with a join this
// node holds - and missing from the first later one is reported as removed by
// a removal of it this node holds from between the two, or else by that later
// checkpoint. Without the records a member that left of its own accord inside
// a checkpoint signed elsewhere cannot be told from a removed one, so it is
// reported too. A checkpoint self - the member this node signs as - signed
// folded exactly the records this node holds, so for it those records say
// whether a leave, a rekey or a removal ended the membership.
//
// A membership a leave or rekey ended still counts as removed if the group
// then removed or banned the member - by a signer with the authority to,
// before any readmission - and that earliest such removal is reported: the
// member signs its own leave and may date it before a removal it sees coming.
// A membership a removal ended is reported by that removal alone; a later
// removal of somebody already removed changes nothing. The same holds whether
// the records are in the window, inside a checkpoint this node signed, or
// held from inside one signed elsewhere.
//
// The group's lock is held only to copy what the answer needs; the work runs
// outside it, in one projection of the held records whatever the number of
// ids and checkpoints - begun at the oldest checkpoint an id needs, and kept
// until a record is applied or the canonical checkpoint moves - and an id
// this node never saw as a member costs no more than a lookup.
func (g *Group) RemovedAt(ids []entmoot.MemberID, self entmoot.MemberID) map[entmoot.MemberID]Removal {
	all := ids == nil
	wanted := make(map[entmoot.MemberID]struct{}, len(ids))
	var current map[entmoot.MemberID]struct{}
	g.mu.RLock()
	if all {
		current = make(map[entmoot.MemberID]struct{}, len(g.state.Members))
		for id := range g.state.Members {
			current[id] = struct{}{}
		}
	}
	for _, id := range ids {
		if _, member := g.state.Members[id]; !member {
			wanted[id] = struct{}{}
		}
	}
	if !all && len(wanted) == 0 {
		g.mu.RUnlock()
		return nil
	}
	applied := g.applied
	window := make([]Record, 0, len(g.records))
	for _, rec := range g.records {
		window = append(window, rec)
	}
	covered := make([]Record, 0, len(g.history))
	for _, rec := range g.history {
		covered = append(covered, rec)
	}
	// A checkpoint is never changed once stored, so sharing it outside the
	// lock is safe.
	chain := slices.Collect(g.canonicalChainLocked())
	appliedAt := maps.Clone(g.removalAppliedAt)
	departedAt := maps.Clone(g.departedAt)
	g.mu.RUnlock()
	if len(chain) == 0 {
		return nil
	}
	// Every non-member a held record or a checkpoint names.
	want := func(id entmoot.MemberID) bool {
		if _, ok := wanted[id]; ok {
			return true
		}
		if !all {
			return false
		}
		if _, member := current[id]; member {
			return false
		}
		wanted[id] = struct{}{}
		return true
	}
	if all {
		for _, cp := range chain {
			for _, member := range cp.Members {
				want(memberIDOf(member))
			}
		}
	}

	// One pass over every held record, resolving each one's member ids once:
	// the records naming a wanted id, and the last moment each was known in.
	held := make(map[entmoot.MemberID][]Record)
	lastSeen := make(map[entmoot.MemberID]int64)
	for _, records := range [][]Record{window, covered} {
		for _, rec := range records {
			var involved [2]entmoot.MemberID
			n := 0
			if subject, err := rec.SubjectMemberID(); err == nil && want(subject) {
				involved[n] = subject
				n++
			}
			if actor, err := entmoot.ResolvedMemberID(rec.Actor); err == nil {
				if want(actor) && (n == 0 || involved[0] != actor) {
					involved[n] = actor
					n++
				}
			}
			for _, id := range involved[:n] {
				held[id] = append(held[id], rec)
				if rec.Kind == KindJoin && rec.Timestamp > lastSeen[id] {
					lastSeen[id] = rec.Timestamp
				}
			}
		}
	}
	for _, cp := range chain {
		for id := range wanted {
			if _, in := cp.member(id); in && cp.Timestamp > lastSeen[id] {
				lastSeen[id] = cp.Timestamp
			}
		}
	}
	// Never a member, as far as this node knows: nothing to report.
	for id := range wanted {
		if _, seen := lastSeen[id]; !seen {
			delete(wanted, id)
		}
	}
	if len(wanted) == 0 {
		return nil
	}

	// Where each wanted id went out, when a checkpoint on the chain took it
	// out: the first checkpoint after it was last known in that no longer
	// lists it (out), and the one before that (previous); -1 for none. The
	// oldest checkpoint any of them needs is where the projection begins.
	type wentOut struct{ out, previous int }
	outs := make(map[entmoot.MemberID]wentOut, len(wanted))
	oldest := 0
	for id := range wanted {
		where := wentOut{out: -1, previous: -1}
		for k := range chain {
			if chain[k].Timestamp <= lastSeen[id] {
				break
			}
			if _, in := chain[k].member(id); !in {
				where.out, where.previous = k, -1
				if k+1 < len(chain) {
					where.previous = k + 1
				}
			}
		}
		outs[id] = where
		oldest = max(oldest, where.out, where.previous)
	}
	endings := g.endingsFrom(chain[:oldest+1], applied, window, covered)

	removed := make(map[entmoot.MemberID]Removal)
	for id := range wanted {
		seen := func(rec Record) Removal {
			return Removal{At: rec.Timestamp, Entry: rec.ID, SeenAt: max(appliedAt[rec.ID], departedAt[id])}
		}
		// decide reads what ended the membership in a projection from the
		// checkpoint with sequence from: a removal is the removal; a leave or
		// a rekey is none, unless the group removed the member after it
		// (removedSince) - a member that signs its own leave, dated before a
		// removal it expects, must not keep the invites issued to it before
		// that removal.
		decide := func(from uint64) bool {
			ending, ok := endings.endedBy(id, from)
			if !ok {
				return false
			}
			if ending.Kind == KindRemove {
				removed[id] = seen(ending)
			} else if after, ok := endings.removedSince(id, from); ok {
				removed[id] = seen(after)
			}
			return true
		}
		// The window, projected from the canonical checkpoint.
		if decide(chain[0].Sequence) {
			continue
		}
		where := outs[id]
		if where.out < 0 {
			continue
		}
		out := &chain[where.out]
		// A checkpoint this node signed folded exactly the records it held,
		// so those records say how the membership ended inside it. Every
		// record held after the previous checkpoint is projected - those the
		// checkpoint folded and those since - so a removal after a leave is
		// found wherever it sits.
		if signer, err := entmoot.ResolvedMemberID(out.Signer); err == nil && signer == self && where.previous >= 0 {
			if decide(chain[where.previous].Sequence) {
				continue
			}
		}
		// A checkpoint signed elsewhere may have folded a removal this node
		// never held - one dated before a leave it does hold, which made that
		// leave count for nothing there - and does not say which, so a
		// departure inside it is a removal: by a removal of the member this
		// node holds from inside it if there is one, or else by the
		// checkpoint. Where this node holds the member's own leave or rekey
		// from inside it and no removal, and the group removed the member
		// after the checkpoint, that removal is the one: the same answer as
		// where this node signed the checkpoint itself.
		var removal *Record
		ownEnding := false
		for _, rec := range held[id] {
			if rec.Timestamp <= lastSeen[id] || rec.Timestamp > out.Timestamp {
				continue
			}
			switch rec.Kind {
			case KindRemove:
				if subject, err := rec.SubjectMemberID(); err == nil && subject == id && (removal == nil || rec.Timestamp > removal.Timestamp) {
					removal = &rec
				}
			case KindLeave, KindRekey:
				if actor, err := entmoot.ResolvedMemberID(rec.Actor); err == nil && actor == id {
					ownEnding = true
				}
			}
		}
		switch {
		case removal != nil:
			removed[id] = seen(*removal)
		case ownEnding:
			if after, ok := endings.removedSince(id, out.Sequence); ok {
				removed[id] = seen(after)
				continue
			}
			fallthrough
		default:
			removed[id] = Removal{At: out.Timestamp, Entry: out.ID, SeenAt: max(appliedAt[out.ID], departedAt[id])}
		}
	}
	return removed
}

// TakeNoticed hands out, and forgets, the members whose removal may have
// begun or changed since it was last called: every member that went out of
// the projected membership and every one a removal this node applied names.
// all reports that every member must be looked at instead - on the first call
// after the group is opened, whose removals no note covers, and after the
// canonical checkpoint has moved, which can change how one ended. A caller
// that could not act on them gives them back with Renotice.
func (g *Group) TakeNoticed() (ids []entmoot.MemberID, all bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	all, g.noticeAll = g.noticeAll, false
	ids = make([]entmoot.MemberID, 0, len(g.noticed))
	for id := range g.noticed {
		ids = append(ids, id)
	}
	g.noticed = nil
	return ids, all
}

// Renotice gives back what TakeNoticed handed out.
func (g *Group) Renotice(ids []entmoot.MemberID, all bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.noticeAll = g.noticeAll || all
	for _, id := range ids {
		g.noticeLocked(id)
	}
}

func (g *Group) noticeLocked(id entmoot.MemberID) {
	if g.noticed == nil {
		g.noticed = make(map[entmoot.MemberID]struct{})
	}
	g.noticed[id] = struct{}{}
}

// endingsCache is a projection RemovedAt made, with what it was made from.
type endingsCache struct {
	canonical entmoot.RosterEntryID
	applied   uint64
	endings   *membershipEndings
}

// endingsFrom returns how memberships ended along chain (newest first, as
// RemovedAt copies it), from its oldest checkpoint on: the projection kept
// from an earlier call when nothing has been applied since, the canonical
// checkpoint is the same and that projection began no later, or else a new
// one, which is kept in its place. applied is g.applied as read with chain,
// window and covered.
func (g *Group) endingsFrom(chain []Checkpoint, applied uint64, window, covered []Record) *membershipEndings {
	canonical, start := chain[0].ID, chain[len(chain)-1].Sequence
	g.endingsMu.Lock()
	cached := g.endingsCache
	g.endingsMu.Unlock()
	if cached.endings != nil && cached.canonical == canonical && cached.applied == applied && cached.endings.from <= start {
		return cached.endings
	}
	oldestFirst := make([]Checkpoint, len(chain))
	for k, cp := range chain {
		oldestFirst[len(chain)-1-k] = cp
	}
	records := make([]Record, 0, len(window)+len(covered))
	records = append(append(records, window...), covered...)
	endings := trackEndings(oldestFirst, records)
	g.endingsMu.Lock()
	g.endingsCache = endingsCache{canonical: canonical, applied: applied, endings: endings}
	g.endingsMu.Unlock()
	return endings
}

func (g *Group) reproject() {
	g.applied++
	base := g.checkpoints[g.canonicalID]
	records := make([]Record, 0, len(g.records))
	for _, rec := range g.records {
		records = append(records, rec)
	}
	state, effective := Project(base, records)
	// Note when members go out, for Removal.SeenAt. The group's first
	// projection has no members before it, so loading notes nothing.
	now := g.now().UnixMilli()
	for id := range g.state.Members {
		if _, still := state.Members[id]; !still {
			if g.departedAt == nil {
				g.departedAt = make(map[entmoot.MemberID]int64)
			}
			g.departedAt[id] = now
			g.noticeLocked(id)
		}
	}
	g.state = state
	g.effective = len(effective)
}

// GroupID identifies the group.
func (g *Group) GroupID() entmoot.GroupID { return g.groupID }

// Canonical returns the checkpoint this node projects from.
func (g *Group) Canonical() Checkpoint {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return cloneCheckpoint(g.checkpoints[g.canonicalID])
}

// CheckpointByID returns a retained checkpoint.
func (g *Group) CheckpointByID(id entmoot.RosterEntryID) (Checkpoint, bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	cp, ok := g.checkpoints[id]
	if !ok {
		return Checkpoint{}, false
	}
	return cloneCheckpoint(cp), true
}

// HasCheckpoint reports whether this node can interpret a checkpoint id: one
// it retains, or an entry of the legacy chain a message may still cite.
func (g *Group) HasCheckpoint(id entmoot.RosterEntryID) bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if _, ok := g.checkpoints[id]; ok {
		return true
	}
	return g.legacy != nil && g.legacy.HasEntry(id)
}

// CheckpointsSince returns retained checkpoints newer than a sequence, oldest
// first, with the one on the canonical chain first within a sequence: a caller
// handed only part of a sequence can then still chain the next one onto it.
func (g *Group) CheckpointsSince(sequence uint64) []Checkpoint {
	g.mu.RLock()
	defer g.mu.RUnlock()
	out := g.checkpointsSinceLocked(sequence)
	for i := range out {
		out[i] = cloneCheckpoint(out[i])
	}
	return out
}

func (g *Group) checkpointsSinceLocked(sequence uint64) []Checkpoint {
	out := make([]Checkpoint, 0, len(g.checkpoints))
	for _, cp := range g.checkpoints {
		if cp.Sequence > sequence || sequence == 0 && cp.Sequence == 0 {
			out = append(out, cp)
		}
	}
	chain := make(map[entmoot.RosterEntryID]struct{}, len(g.checkpoints))
	for cp := range g.canonicalChainLocked() {
		chain[cp.ID] = struct{}{}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Sequence != out[j].Sequence {
			return out[i].Sequence < out[j].Sequence
		}
		_, iOnChain := chain[out[i].ID]
		_, jOnChain := chain[out[j].ID]
		if iOnChain != jOnChain {
			return iOnChain
		}
		return bytes.Compare(out[i].ID[:], out[j].ID[:]) < 0
	})
	return out
}

// Pending returns the records a peer still needs: the ones this node holds
// that the canonical checkpoint has not folded in.
//
// Records covered by the canonical checkpoint are deliberately excluded even
// though they are still on disk. They are kept for one checkpoint of lag, so a
// peer arriving at the previous checkpoint can re-verify the newest one; a
// peer arriving at the newest checkpoint would reject them as stale, and
// serving records a receiver must refuse is worse than serving none.
func (g *Group) Pending() []Record {
	g.mu.RLock()
	defer g.mu.RUnlock()
	out := make([]Record, 0, len(g.records))
	for _, rec := range g.records {
		if g.recordCoveredLocked(rec) {
			continue
		}
		out = append(out, cloneRecord(rec))
	}
	sortRecords(out)
	return out
}

// PendingFor returns the records this node holds that BASE has not folded in,
// which is what a peer arriving at base still needs.
//
// Pending answers the same question against this node's own canonical
// checkpoint, and that is the wrong bound to use for somebody else: the
// records are kept for one checkpoint of lag, so a peer whose own coverage
// bound is lower than ours - it is behind, or its bound moved backwards when
// a branch that reaches further while dated earlier won its walk - needs
// exactly the records we call covered and still hold. Serving them is safe in
// both directions: the receiver refuses anything its own checkpoint already
// accounts for, and a peer in step with us gets the same set Pending would
// have returned.
func (g *Group) PendingFor(base Checkpoint) []Record {
	g.mu.RLock()
	defer g.mu.RUnlock()
	out := make([]Record, 0, len(g.records))
	for _, rec := range g.records {
		if coveredBy(base, rec) {
			continue
		}
		out = append(out, cloneRecord(rec))
	}
	sortRecords(out)
	return out
}

// EffectivePendingCount is how many retained records changed the state, which
// is what the checkpoint cadence counts.
func (g *Group) EffectivePendingCount() int {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.effective
}

// HasRecord reports whether this node already holds a record.
func (g *Group) HasRecord(id entmoot.RosterEntryID) bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	_, ok := g.records[id]
	return ok
}

// State returns a copy of the projected membership.
func (g *Group) State() State {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.copyStateLocked()
}

func (g *Group) copyStateLocked() State {
	out := State{
		Founder:        cloneNodeInfo(g.state.Founder),
		Members:        make(map[entmoot.MemberID]entmoot.NodeInfo, len(g.state.Members)),
		Policy:         g.state.Policy.Clone(),
		Banned:         make(map[entmoot.MemberID]struct{}, len(g.state.Banned)),
		RevokedInvites: make(map[[32]byte]struct{}, len(g.state.RevokedInvites)),
		InviteUses:     make(map[[32]byte]int, len(g.state.InviteUses)),
	}
	for id, info := range g.state.Members {
		out.Members[id] = cloneNodeInfo(info)
	}
	for id := range g.state.Banned {
		out.Banned[id] = struct{}{}
	}
	for nonce := range g.state.RevokedInvites {
		out.RevokedInvites[nonce] = struct{}{}
	}
	for nonce, count := range g.state.InviteUses {
		out.InviteUses[nonce] = count
	}
	return out
}

// Founder returns the group's anchor identity.
func (g *Group) Founder() entmoot.NodeInfo {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return cloneNodeInfo(g.state.Founder)
}

// Policy returns the current rules.
func (g *Group) Policy() Policy {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.state.Policy.Clone()
}

// Admins returns the delegated-admin set.
func (g *Group) Admins() []entmoot.MemberID {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return append([]entmoot.MemberID(nil), g.state.Policy.Admins...)
}

// CanAdminister reports whether id may author authority records.
func (g *Group) CanAdminister(id entmoot.MemberID) bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.state.CanAdminister(id)
}

// RemovalTakesEffect reports whether a remove or ban of subject that actor
// signs now would take effect, by the rule the projection applies: actor must
// administer the group and, unless it is the founder, may not remove the
// founder or another admin.
func (g *Group) RemovalTakesEffect(actor, subject entmoot.MemberID) bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.state.CanAdminister(actor) && g.state.MayRemove(actor, subject)
}

// IsMemberID reports current membership.
func (g *Group) IsMemberID(id entmoot.MemberID) bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	_, ok := g.state.Members[id]
	return ok
}

// RemovalProof returns the record this node's own projection acted on when it
// dropped a member, while that record is still held. It is what a node can
// hand to the member itself: a signed statement the member can check, chosen
// by the same rule that decided the outcome here.
//
// The question is deliberately "did this record take effect?", not "may its
// author administer the group now". Authority is judged when a record applies,
// and the order in an eviction is often admin-removes-member then
// founder-removes-admin: asking about present authority would withhold the one
// record that explains the removal, in exactly the case where it matters.
func (g *Group) RemovalProof(member entmoot.MemberID) ([]Record, bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	// A member still in the group has no removal to be shown. Its only caller
	// today asks after a refusal, and a refused caller is not a member, so
	// this cannot fire through that path; it is here because the method is
	// exported and its answer would otherwise depend on the caller having
	// checked first.
	if _, still := g.state.Members[member]; still {
		return nil, false
	}
	records := make([]Record, 0, len(g.records))
	for _, rec := range g.records {
		records = append(records, rec)
	}
	_, effective := Project(g.checkpoints[g.canonicalID], records)
	for i := len(effective) - 1; i >= 0; i-- {
		rec := effective[i]
		if rec.Kind != KindRemove {
			continue
		}
		subject, err := rec.SubjectMemberID()
		if err != nil || subject != member {
			continue
		}
		// The removal alone may not convince its subject: if a delegated
		// admin signed it, the subject needs the grant that gave that admin
		// authority, which it may never have seen. Every effective policy
		// record ordered before the removal travels with it — not only the
		// one that authorised this remover, because working out which grants
		// a projection leaned on means re-deriving the projection, and the
		// whole set is small, bounded by the checkpoint cadence, and made of
		// the same kind of statement.
		//
		// Policy records say who may act, not who is in the group, so the
		// disclosure is bounded to the admin set's history in this window: a
		// node learns why it was removed without being handed the membership
		// it no longer belongs to.
		proof := make([]Record, 0, 4)
		for _, candidate := range effective[:i] {
			if candidate.Kind == KindPolicy {
				proof = append(proof, cloneRecord(candidate))
			}
		}
		return append(proof, cloneRecord(rec)), true
	}
	return nil, false
}

// BannedIDs returns the identities currently barred from rejoining, sorted.
// It comes from the projection, not from the canonical checkpoint: a ban that
// arrived as a record and has not been folded in yet still bars its subject,
// and an operator reading a ban list needs to see it.
func (g *Group) BannedIDs() []entmoot.MemberID {
	g.mu.RLock()
	defer g.mu.RUnlock()
	out := make([]entmoot.MemberID, 0, len(g.state.Banned))
	for id := range g.state.Banned {
		out = append(out, id)
	}
	sortMemberIDs(out)
	return out
}

// IsBanned reports whether id is barred from rejoining.
func (g *Group) IsBanned(id entmoot.MemberID) bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	_, banned := g.state.Banned[id]
	return banned
}

// MemberInfoByID returns a current member's record.
func (g *Group) MemberInfoByID(id entmoot.MemberID) (entmoot.NodeInfo, bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	info, ok := g.state.Members[id]
	if !ok {
		return entmoot.NodeInfo{}, false
	}
	return cloneNodeInfo(info), true
}

// MemberIDs returns the current membership, sorted.
func (g *Group) MemberIDs() []entmoot.MemberID {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.state.MemberIDs()
}

// ReachableMemberInfos is who this node may talk to about membership: every
// current member, plus the membership of the canonical checkpoint it last
// moved BACKWARDS from. Current members come first, deduplicated, each entry
// carrying the NodeInfo its source recorded.
//
// The second half exists because the current projection is the wrong list to
// ask when the projection itself is what went wrong. If this node's coverage
// bound moves backwards - a branch that reaches further while dated earlier
// wins, see the KNOWN GAP on settleCanonicalLocked - the members it lost are
// exactly the peers holding the records that would restore them, and asking
// only the survivors can never get them back.
//
// It is what the rewind actually dropped, recorded when it happened, rather
// than anything inferred from the checkpoints still on disk. Inference does
// not work here: a retained checkpoint dated after the canonical one can be a
// losing sibling that predates an eviction, so reading those would name
// identities the group has removed, while reading only the newest of them
// misses the very member a rewind dropped whenever a later-dated sibling is
// also retained. Identities banned by the group as it stands now are
// excluded, because the branch this node has adopted may have banned somebody
// the branch it left had not.
func (g *Group) ReachableMemberInfos() []entmoot.NodeInfo {
	g.mu.RLock()
	defer g.mu.RUnlock()
	out := make([]entmoot.NodeInfo, 0, len(g.state.Members)+len(g.rewoundMembers))
	seen := make(map[entmoot.MemberID]struct{}, len(g.state.Members)+len(g.rewoundMembers))
	add := func(id entmoot.MemberID, info entmoot.NodeInfo) {
		if _, already := seen[id]; already {
			return
		}
		seen[id] = struct{}{}
		out = append(out, cloneNodeInfo(info))
	}
	// Current members are never filtered: a member that left and rejoined, or
	// was removed and readmitted, is a member.
	if founder, err := entmoot.ResolvedMemberID(g.state.Founder); err == nil {
		add(founder, g.state.Founder)
	}
	for _, id := range g.state.MemberIDs() {
		add(id, g.state.Members[id])
	}
	ids := make([]entmoot.MemberID, 0, len(g.rewoundMembers))
	for id := range g.rewoundMembers {
		if _, banned := g.state.Banned[id]; banned {
			continue
		}
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return bytes.Compare(ids[i][:], ids[j][:]) < 0 })
	for _, id := range ids {
		add(id, g.rewoundMembers[id])
	}
	return out
}

// RewoundMemberInfos is the second half of ReachableMemberInfos on its own:
// the members a rewind dropped, excluding any the current projection already
// holds or the adopted branch bans. It is empty in the ordinary case.
//
// A caller that can only reach a few peers needs this separately, because the
// current membership comes first in the combined list and a group with more
// addressable members than the caller's fan-out would never get to the part
// that repairs anything.
func (g *Group) RewoundMemberInfos() []entmoot.NodeInfo {
	g.mu.RLock()
	defer g.mu.RUnlock()
	ids := make([]entmoot.MemberID, 0, len(g.rewoundMembers))
	for id := range g.rewoundMembers {
		if _, banned := g.state.Banned[id]; banned {
			continue
		}
		if _, member := g.state.Members[id]; member {
			continue
		}
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return bytes.Compare(ids[i][:], ids[j][:]) < 0 })
	out := make([]entmoot.NodeInfo, 0, len(ids))
	for _, id := range ids {
		out = append(out, cloneNodeInfo(g.rewoundMembers[id]))
	}
	return out
}

// MemberAt answers whether a member could author a message that cites a
// checkpoint at a timestamp, which is what verifying an old message needs. The
// message commits to that roster position: the cited checkpoint plus the
// signed records the publisher could have folded onto it, up to the instant it
// claims. So the answer is the projection at that position, not membership now
// - a member that has since left still authored what it signed while it was
// in, and a member never authors at a position its own leave or removal
// already precedes.
//
// The position is read from the newest checkpoint on the canonical chain from
// the cited one that is not later than atMS, plus the records after it up to
// atMS, ordered exactly as the projection orders them. A message dated before
// the checkpoint it cites is judged at that checkpoint, the earliest position
// consistent with having cited it. Records a later checkpoint retired are
// still consulted, from the history settleCanonicalLocked moves them into.
//
// A checkpoint proves membership at its own position only, never across the
// window before it. So when a later checkpoint closes the window and the
// member's standing moves inside it, the records this node holds must
// reproduce that checkpoint before they can place the member; a node missing
// some of them answers not a member rather than guess. The list the
// checkpoint's signer signed for the window decides instead when this node has
// it (see SignedWindow).
//
// known is false when the id means nothing to this node, so the caller can
// hold the message rather than reject it.
func (g *Group) MemberAt(id entmoot.MemberID, checkpoint entmoot.RosterEntryID, atMS int64) (info entmoot.NodeInfo, active bool, known bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if _, ok := g.checkpoints[checkpoint]; !ok {
		if g.legacy != nil {
			return g.legacy.MemberAt(id, checkpoint)
		}
		return entmoot.NodeInfo{}, false, false
	}
	path := g.chainFromLocked(checkpoint)
	at := 0
	for i := 1; i < len(path) && path[i].Timestamp <= atMS; i++ {
		at = i
	}
	base := path[at]
	var next Checkpoint
	closed := at+1 < len(path) && atMS >= base.Timestamp
	if closed {
		next = path[at+1]
	}
	var window []Record
	signed, isSigned := g.windows[next.ID]
	if closed && isSigned {
		for _, rec := range signed.Records {
			if rec.Timestamp <= atMS {
				window = append(window, rec)
			}
		}
	} else {
		window = g.windowLocked(base, atMS)
	}
	moved := slices.ContainsFunc(window, func(rec Record) bool { return recordMoves(rec, id) })
	if closed && !isSigned {
		_, inBase := base.member(id)
		_, inNext := next.member(id)
		if moved || inBase != inNext {
			if _, complete := windowReproduces(base, next, g.windowLocked(base, next.Timestamp)); !complete {
				return entmoot.NodeInfo{}, false, true
			}
		}
	}
	// Only a record that moves the member can change whether it is one, so
	// the checkpoint alone answers unless such a record falls in the window.
	member, present := base.member(id)
	if moved {
		state, _ := Project(base, window)
		member, present = state.Members[id]
	}
	if !present {
		return entmoot.NodeInfo{}, false, true
	}
	return cloneNodeInfo(member), true, true
}

// AuthorTime returns the time a member dates a message it writes at nowMS
// citing checkpoint: nowMS, unless the member was not one yet then. SignRecord
// dates a join after everything the group holds, so on a clock that runs
// behind, a join lies ahead of now; a message dated before it is refused by
// every node that learns of it from history (see MemberAt).
func (g *Group) AuthorTime(id entmoot.MemberID, checkpoint entmoot.RosterEntryID, nowMS int64) int64 {
	if _, active, _ := g.MemberAt(id, checkpoint, nowMS); active {
		return nowMS
	}
	g.mu.RLock()
	var later []int64
	for _, rec := range g.records {
		if rec.Timestamp > nowMS && recordMoves(rec, id) {
			later = append(later, rec.Timestamp)
		}
	}
	g.mu.RUnlock()
	slices.Sort(later)
	for _, at := range later {
		if _, active, _ := g.MemberAt(id, checkpoint, at); active {
			return at
		}
	}
	return nowMS
}

// canonicalChainLocked yields the retained canonical chain, newest first.
func (g *Group) canonicalChainLocked() iter.Seq[Checkpoint] {
	return func(yield func(Checkpoint) bool) {
		cp, ok := g.checkpoints[g.canonicalID]
		for n := 0; ok && n < len(g.checkpoints) && yield(cp); n++ {
			cp, ok = g.checkpoints[cp.Previous]
		}
	}
}

// CheckpointRef names a checkpoint without its contents.
type CheckpointRef struct {
	ID       entmoot.RosterEntryID
	Sequence uint64
}

// CanonicalChain names the retained checkpoints that lead to the canonical one,
// newest first.
func (g *Group) CanonicalChain() []CheckpointRef {
	g.mu.RLock()
	defer g.mu.RUnlock()
	var chain []CheckpointRef
	for cp := range g.canonicalChainLocked() {
		chain = append(chain, CheckpointRef{cp.ID, cp.Sequence})
	}
	return chain
}

// chainFromLocked returns the canonical chain from a retained checkpoint to the
// canonical one, oldest first. A checkpoint off that chain stands alone.
func (g *Group) chainFromLocked(from entmoot.RosterEntryID) []Checkpoint {
	var reversed []Checkpoint
	for cp := range g.canonicalChainLocked() {
		reversed = append(reversed, cp)
		if cp.ID == from {
			slices.Reverse(reversed)
			return reversed
		}
	}
	return []Checkpoint{g.checkpoints[from]}
}

// windowLocked returns every record this node holds, live or retired, that base
// does not account for and that is dated no later than throughMS.
func (g *Group) windowLocked(base Checkpoint, throughMS int64) []Record {
	var window []Record
	for _, held := range []map[entmoot.RosterEntryID]Record{g.records, g.history} {
		for _, rec := range held {
			if rec.Timestamp <= throughMS && !coveredBy(base, rec) {
				window = append(window, rec)
			}
		}
	}
	return window
}

// recordMoves reports whether a record can change id's own standing: as the
// subject it admits, removes, bans or rekeys onto, or as the actor that joins,
// leaves or rekeys away. An authority record changes its subject, not its
// signer.
func recordMoves(rec Record, id entmoot.MemberID) bool {
	if subject, err := rec.SubjectMemberID(); err == nil && subject == id {
		return true
	}
	return !rec.IsAuthority() && actorIs(rec, id)
}

// Legacy exposes the linear chain this group upgraded from, when one is still
// on disk. Historical messages that cite a chain entry are verified against it.
func (g *Group) Legacy() *LegacyChain {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.legacy
}

// ClaimWriter takes the single-writer lease. The first time, it also puts the
// store in order; what fails there is tried again after the next Open.
func (g *Group) ClaimWriter() error {
	if err := g.lease.claim(); err != nil {
		return err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.verified == nil {
		return nil
	}
	ctx := context.Background()
	warn := func(message string, err error) {
		if err != nil {
			g.logger.Warn(message, slog.String("group_id", g.groupID.String()), slog.String("err", err.Error()))
		}
	}
	// An earlier version may have chosen by other rules. The choice must depend
	// only on the checkpoints held, not on when the next one arrives.
	warn("membership: canonical checkpoint not chosen again", g.settleCanonicalLocked())
	warn("membership: checkpoints not converted to deltas", storeAsDeltas(ctx, g.db, g.checkpoints, g.verified))
	warn("membership: verified rows not remembered", g.verified.save(ctx, g.db))
	warn("membership: store not shrunk", shrinkStore(ctx, g.db))
	g.verified = nil
	return nil
}

// Close releases the store and the lease.
func (g *Group) Close() error {
	var err error
	g.closeOnce.Do(func() {
		leaseErr := g.lease.close()
		dbErr := g.db.Close()
		if leaseErr != nil {
			err = leaseErr
			return
		}
		if dbErr != nil {
			err = fmt.Errorf("membership: close store: %w", dbErr)
		}
	})
	return err
}

// Discard closes the group and deletes its membership store. It exists for a
// join that did not complete: AdoptForJoin creates the store before the join
// is accepted, and a store left behind by a refused join would make running
// the join again fail with ErrExists. Only the store goes; whatever else the
// group directory holds is left alone.
func (g *Group) Discard() error {
	if err := g.lease.claim(); err != nil {
		_ = g.Close()
		return err
	}
	var removeErr error
	g.closeOnce.Do(func() {
		removeErr = g.db.Close()
		if err := removeStoreFiles(g.dir); err != nil && removeErr == nil {
			removeErr = err
		}
		if err := g.lease.close(); err != nil && removeErr == nil {
			removeErr = err
		}
	})
	if removeErr != nil {
		return fmt.Errorf("membership: discard store: %w", removeErr)
	}
	return nil
}

// removeStoreFiles deletes a group's membership store and its SQLite side
// files. The caller holds the writer lease and has closed the store.
func removeStoreFiles(dir string) error {
	db := filepath.Join(dir, storeFileName)
	var errs []error
	for _, path := range []string{db, db + "-wal", db + "-shm", db + "-journal"} {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, err)
		}
	}
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("membership: remove store: %w", err)
	}
	return nil
}

// Apply stores one record and re-projects. Applying a record twice is a no-op,
// so a peer may send the same record repeatedly.
func (g *Group) Apply(rec Record) (bool, error) {
	applied, err := g.apply(rec)
	if applied {
		g.changed()
	}
	return applied, err
}

func (g *Group) apply(rec Record) (bool, error) {
	if err := VerifyRecord(rec); err != nil {
		return false, err
	}
	if rec.GroupID != g.groupID {
		return false, fmt.Errorf("%w: record names group %s", entmoot.ErrRosterReject, rec.GroupID.String())
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, exists := g.records[rec.ID]; exists {
		return false, nil
	}
	if err := g.verifyRecordClockLocked(rec); err != nil {
		return false, err
	}
	// The same predicate the projection skips on, not a restatement of it:
	// see coveredBy.
	if g.recordCoveredLocked(rec) {
		return false, ErrStale
	}
	ctx := context.Background()
	tx, err := g.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("membership: begin apply: %w", err)
	}
	if err := insertRecordTx(ctx, tx, rec); err != nil {
		_ = tx.Rollback()
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("membership: commit record: %w", err)
	}
	g.records[rec.ID] = cloneRecord(rec)
	if rec.Kind == KindRemove {
		if g.removalAppliedAt == nil {
			g.removalAppliedAt = make(map[entmoot.RosterEntryID]int64)
		}
		g.removalAppliedAt[rec.ID] = g.now().UnixMilli()
		if subject, err := rec.SubjectMemberID(); err == nil {
			g.noticeLocked(subject)
		}
	}
	g.reproject()
	return true, nil
}

// ApplyCheckpoint stores a checkpoint, choosing it as canonical when it
// supersedes the current one. Its signer's authority is judged from the
// checkpoint before it. Its contents are final even where this node holds
// records inside its window that it does not reflect, with one exception: a
// checkpoint the founder did not sign may not drop a founder-signed record
// this node holds (see verifyFounderRecordsKeptLocked).
//
// It reports whether it stored the checkpoint. If it did, an error means that
// only the move to the canonical checkpoint failed (see Settle).
func (g *Group) ApplyCheckpoint(cp Checkpoint) (bool, error) {
	applied, err := g.applyCheckpoint(cp)
	if applied {
		g.changed()
	}
	return applied, err
}

// Settle moves to the checkpoint the group's rule chooses if the last attempt
// could not be stored. A checkpoint is stored before the move to it, so without
// this the node would hold it, be offered it no more, and stay where it was.
func (g *Group) Settle() error {
	g.mu.Lock()
	if !g.unsettled {
		g.mu.Unlock()
		return nil
	}
	err := g.settleCanonicalLocked()
	g.mu.Unlock()
	if err == nil {
		g.changed()
	}
	return err
}

func (g *Group) applyCheckpoint(cp Checkpoint) (bool, error) {
	if err := VerifyCheckpoint(cp); err != nil {
		return false, err
	}
	if cp.GroupID != g.groupID {
		return false, fmt.Errorf("%w: checkpoint names group %s", entmoot.ErrRosterReject, cp.GroupID.String())
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.verifyCheckpointClockLocked(cp); err != nil {
		return false, err
	}
	if _, exists := g.checkpoints[cp.ID]; exists {
		return false, nil
	}
	previous, ok := g.checkpoints[cp.Previous]
	if !ok {
		return false, ErrUnknownPrevious
	}
	if cp.Sequence != previous.Sequence+1 {
		return false, fmt.Errorf("%w: checkpoint %d does not follow %d", entmoot.ErrRosterReject, cp.Sequence, previous.Sequence)
	}
	// A checkpoint's timestamp must advance. Retirement drops records through
	// the PREVIOUS checkpoint's timestamp while coverage bounds at the
	// canonical one, so a backdated successor would retire records it does not
	// cover - the same asymmetry coveredBy exists to close, re-entered from
	// the other side. SignCheckpoint always advances (see below); nothing
	// checked it on a checkpoint arriving from a peer.
	if cp.Timestamp <= previous.Timestamp {
		return false, fmt.Errorf("%w: checkpoint %d is dated %d, not after its predecessor at %d",
			entmoot.ErrRosterReject, cp.Sequence, cp.Timestamp, previous.Timestamp)
	}
	if err := g.verifyCheckpointAuthorityLocked(cp, previous); err != nil {
		return false, err
	}
	if window, ok := g.projectWindowLocked(cp, previous); ok {
		if err := g.verifyFounderRecordsKeptLocked(cp, window); err != nil {
			return false, err
		}
		g.noteCheckpointDisagreementLocked(cp, window.state)
	}

	ctx := context.Background()
	tx, err := g.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("membership: begin apply checkpoint: %w", err)
	}
	delta, err := storeDeltaTx(ctx, tx, previous, cp)
	if err == nil && delta == nil {
		err = insertCheckpointTx(ctx, tx, cp, false)
	}
	if err != nil {
		_ = tx.Rollback()
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("membership: commit checkpoint: %w", err)
	}
	g.retainLocked(cloneCheckpoint(cp))
	if err := g.settleCanonicalLocked(); err != nil {
		return true, err
	}
	return true, nil
}

// MaxRecordSkew bounds how far ahead of this node's clock a record may be
// dated. Timestamps decide the order records merge in, so an unbounded one is
// authority: a member could date a record years ahead and win every contest
// about itself until that date — re-admitting itself over a removal, or
// keeping a membership it has left — without holding any authority at all.
//
// The bound is generous enough for real clock drift and short enough that a
// future-dated record is refused rather than stored, since a record this node
// refuses to hold is one it will never serve to anybody else.
const MaxRecordSkew = 5 * time.Minute

func (g *Group) verifyRecordClockLocked(rec Record) error {
	if limit := g.now().Add(MaxRecordSkew).UnixMilli(); rec.Timestamp > limit {
		return fmt.Errorf("%w: record is dated %d, more than %s ahead of this node's clock",
			entmoot.ErrRosterReject, rec.Timestamp, MaxRecordSkew)
	}
	return nil
}

// maxCheckpointSkew bounds how far ahead of this node's clock a checkpoint may
// be dated. A checkpoint's timestamp decides which records it covers, so one
// dated next year would make every legitimate record stale and freeze the node
// until that date arrived.
const maxCheckpointSkew = 5 * time.Minute

func (g *Group) verifyCheckpointClockLocked(cp Checkpoint) error {
	if limit := g.now().Add(maxCheckpointSkew).UnixMilli(); cp.Timestamp > limit {
		return fmt.Errorf("%w: checkpoint is dated %d, more than %s ahead of this node's clock",
			entmoot.ErrRosterReject, cp.Timestamp, maxCheckpointSkew)
	}
	return nil
}

// verifyLegacyAnchorLocked binds a checkpoint that claims to replace a linear
// roster chain to the chain this node actually holds. Without this the
// LegacyHead field is decoration: a checkpoint could claim any upgrade, or
// none, and be believed either way.
//
// Only Adopt calls it, and that is the whole reachable surface: a checkpoint
// may name a legacy head only at sequence zero (VerifyCheckpoint), and a
// sequence-zero checkpoint cannot arrive through ApplyCheckpoint, which
// requires a predecessor this node already holds.
func (g *Group) verifyLegacyAnchorLocked(cp Checkpoint) error {
	if g.legacy == nil {
		if cp.LegacyHead != nil {
			return fmt.Errorf("%w: checkpoint claims to replace a roster chain this node does not hold",
				entmoot.ErrRosterReject)
		}
		return nil
	}
	if cp.LegacyHead == nil {
		// Only a root may be silent about the chain: later checkpoints
		// inherit the claim their ancestor made.
		if _, held := g.checkpoints[cp.Previous]; held {
			return nil
		}
		return fmt.Errorf("%w: checkpoint does not name the roster chain it replaces",
			entmoot.ErrRosterReject)
	}
	if *cp.LegacyHead != g.legacy.Head() {
		return fmt.Errorf("%w: checkpoint names roster chain head %s, this node holds %s",
			entmoot.ErrRosterReject, cp.LegacyHead.String(), g.legacy.Head().String())
	}
	return nil
}

// verifyCheckpointAuthorityLocked requires the signer to have been able to
// author a checkpoint at the previous one: the founder, or an admin that was
// then an unbanned member.
func (g *Group) verifyCheckpointAuthorityLocked(cp, previous Checkpoint) error {
	signer, err := entmoot.ResolvedMemberID(cp.Signer)
	if err != nil {
		return fmt.Errorf("%w: %v", entmoot.ErrRosterReject, err)
	}
	// Authority comes from the PREVIOUS checkpoint and nothing else.
	//
	// Not from the checkpoint's own claim: its signer writes that claim, so a
	// peer could name itself an admin and be believed by any node holding no
	// record in the covered window — a joiner's position, and a quiet node's.
	//
	// And not from the records in the window either, tempting as that is for
	// an admin granted mid-window. If a checkpoint could only be judged by a
	// node that holds those records, then a node without them cannot follow
	// the chain at all: it would refuse that checkpoint and then refuse every
	// later one for naming an unknown previous. The cost of this rule is one
	// cadence of patience — a freshly granted admin signs the checkpoint after
	// next — and the benefit is that every checkpoint is verifiable by every
	// node from its predecessor alone.
	authority := stateFrom(previous)
	if !authority.CanAdminister(signer) {
		return fmt.Errorf("%w: %s may not sign a checkpoint for this group", ErrNotAuthorised, signer.String())
	}
	if !authority.IsFounder(signer) {
		member, ok := authority.Members[signer]
		if !ok || !bytes.Equal(member.EntmootPubKey, cp.Signer.EntmootPubKey) {
			return fmt.Errorf("%w: checkpoint signer key does not match the group's record for it", ErrNotAuthorised)
		}
	}
	if founder, err := entmoot.ResolvedMemberID(cp.Founder); err != nil ||
		founder != mustMemberID(previous.Founder) || !bytes.Equal(cp.Founder.EntmootPubKey, previous.Founder.EntmootPubKey) {
		return fmt.Errorf("%w: checkpoint changes the group's founder", entmoot.ErrRosterReject)
	}
	if err := verifyPolicyFromFounder(cp, previous); err != nil {
		return err
	}
	return verifyFounderDeparted(cp, previous)
}

// A checkpoint is final even where it differs from records this node holds in
// its window, because a node cannot tell a wrong checkpoint from an honest one
// whose signer lacked some of those records:
//
//   - a record dated inside the window that reached the signer only after it
//     signed is refused there as stale, by design, so it never reaches the
//     checkpoint;
//   - a node that missed some of the window's records projects only part of
//     the window, and once a later checkpoint lands the peers that held the
//     rest retire them and stop serving them.
//
// Refusing in either case leaves the node unable to follow the chain for good,
// since every later checkpoint names the refused one. Such records become
// stale here exactly as they are on the signer's node.
//
// The founder's own records are the exception, for checkpoints somebody else
// signed: policy, removals, unbans and invite revocations are how the founder
// takes authority away, and a delegated admin could otherwise seal a later
// sibling that leaves out its own demotion or removal and win the sequence on
// every node. Each founder record is judged by its own effect, so an admin's
// checkpoint that merely lacks members' records is still adopted:
//
//   - a policy record by whether the checkpoint seals the newest one, counting
//     the one the checkpoint carries: a node holding only some of the
//     founder's policy changes then accepts the founder's current policy;
//   - a removal or unban by the subject's membership and ban;
//   - a revocation by whether the sealed state revokes the invite.
//
// Retired records count as much as live ones. Once the founder's next
// checkpoint is canonical its window's records move to history, and a sibling
// the admin withheld until then must still meet them. A founder record the
// admin had honestly not received yet is refused the same way; the founder's
// daemon seals such changes itself (see SealDue).

// windowProjection is the state this node's own window records, and the policy
// record the checkpoint carries, project from the checkpoint's predecessor,
// with the founder-signed records this node holds.
type windowProjection struct {
	state   State
	founder []Record
}

// projectWindowLocked projects the records this node holds inside the window a
// checkpoint claims to cover. ok is false when this node holds none of them, in
// which case the node has nothing of its own to compare the checkpoint with.
func (g *Group) projectWindowLocked(cp, previous Checkpoint) (windowProjection, bool) {
	founderID, founderErr := entmoot.ResolvedMemberID(previous.Founder)
	var relevant, founderRecords []Record
	relevant = g.retiredBetweenLocked(previous.Timestamp, cp.Timestamp)
	for _, rec := range g.records {
		if rec.Timestamp >= previous.Timestamp && rec.Timestamp <= cp.Timestamp {
			relevant = append(relevant, rec)
		}
	}
	if len(relevant) == 0 {
		return windowProjection{}, false
	}
	for _, rec := range relevant {
		if actor, err := rec.ActorMemberID(); err == nil && founderErr == nil && actor == founderID &&
			bytes.Equal(rec.Actor.EntmootPubKey, previous.Founder.EntmootPubKey) {
			founderRecords = append(founderRecords, rec)
		}
	}
	if cp.FounderPolicy != nil {
		relevant = append(relevant, *cp.FounderPolicy)
	}
	projected, _ := Project(previous, relevant)
	return windowProjection{state: projected, founder: founderRecords}, true
}

// verifyFounderRecordsKeptLocked refuses a checkpoint the founder did not sign
// when it disagrees with this node's window on something a founder-signed
// record in that window decides. See the comment above windowProjection.
func (g *Group) verifyFounderRecordsKeptLocked(cp Checkpoint, window windowProjection) error {
	if founderSigned(cp) || len(window.founder) == 0 {
		return nil
	}
	signer := mustMemberID(cp.Signer)
	sealed := stateFrom(cp)
	local := window.state
	for _, rec := range window.founder {
		kept := true
		switch rec.Kind {
		case KindPolicy:
			kept = samePolicy(local.Policy, sealed.Policy)
		case KindRemove, KindUnban:
			subject, err := rec.SubjectMemberID()
			if err != nil {
				continue
			}
			_, localMember := local.Members[subject]
			_, sealedMember := sealed.Members[subject]
			_, localBanned := local.Banned[subject]
			_, sealedBanned := sealed.Banned[subject]
			kept = localMember == sealedMember && localBanned == sealedBanned
		case KindRevokeInvite:
			_, sealedRevoked := sealed.RevokedInvites[rec.InviteNonce]
			kept = sealedRevoked
		}
		if !kept {
			return fmt.Errorf("%w: %s record %s at %d, checkpoint %d by %s",
				ErrFounderRecordDropped, rec.Kind, rec.ID.String(), rec.Timestamp, cp.Sequence, signer.String())
		}
	}
	return nil
}

// noteCheckpointDisagreementLocked logs which parts of an adopted checkpoint
// differ from what this node's own window records project.
func (g *Group) noteCheckpointDisagreementLocked(cp Checkpoint, local State) {
	sealed := stateFrom(cp)
	if sameMembership(local, sealed) {
		return
	}
	onlyLocal, onlySealed := 0, 0
	for id := range local.Members {
		if _, ok := sealed.Members[id]; !ok {
			onlyLocal++
		}
	}
	for id := range sealed.Members {
		if _, ok := local.Members[id]; !ok {
			onlySealed++
		}
	}
	g.logger.Warn("membership: adopting a checkpoint that differs from records held here",
		slog.String("group", g.groupID.String()),
		slog.Uint64("sequence", cp.Sequence),
		slog.String("checkpoint", cp.ID.String()),
		slog.Bool("founder_signed", founderSigned(cp)),
		slog.Int("members_only_here", onlyLocal),
		slog.Int("members_only_sealed", onlySealed),
		slog.Int("banned_local", len(local.Banned)),
		slog.Int("banned_sealed", len(sealed.Banned)),
		slog.Bool("policy_differs", !samePolicy(local.Policy, sealed.Policy)),
		slog.Int("revoked_local", len(local.RevokedInvites)),
		slog.Int("revoked_sealed", len(sealed.RevokedInvites)))
}

func samePolicy(left, right Policy) bool {
	if left.JoinRule != right.JoinRule || left.CheckpointEvery != right.CheckpointEvery ||
		len(left.Admins) != len(right.Admins) {
		return false
	}
	for i := range left.Admins {
		if left.Admins[i] != right.Admins[i] {
			return false
		}
	}
	return true
}

func sameMembership(left, right State) bool {
	if len(left.Members) != len(right.Members) || len(left.Banned) != len(right.Banned) ||
		len(left.RevokedInvites) != len(right.RevokedInvites) {
		return false
	}
	for id, info := range left.Members {
		other, ok := right.Members[id]
		if !ok || !bytes.Equal(info.EntmootPubKey, other.EntmootPubKey) {
			return false
		}
	}
	for id := range left.Banned {
		if _, ok := right.Banned[id]; !ok {
			return false
		}
	}
	for nonce := range left.RevokedInvites {
		if _, ok := right.RevokedInvites[nonce]; !ok {
			return false
		}
	}
	if !samePolicy(left.Policy, right.Policy) {
		return false
	}
	for nonce, count := range left.InviteUses {
		if right.InviteUses[nonce] != count {
			return false
		}
	}
	for nonce, count := range right.InviteUses {
		if left.InviteUses[nonce] != count {
			return false
		}
	}
	return true
}

// settleCanonicalLocked picks the canonical checkpoint and retires what it
// covers. Two admins may sign a checkpoint for the same sequence; the LATER
// one wins, the founder's signature breaks a tie at one timestamp, and the id
// breaks the rest - see checkpointBeats - so every node picks the same one
// without negotiating.
//
// KNOWN GAP: the walk ranks branches by how far they reach BEFORE that rule
// runs, so a longer branch dated earlier than the current canonical still
// wins, and retirement here has already deleted the records behind the loser.
// A member admitted on the losing branch is then lost, exactly as it was
// before checkpoints were ordered by timestamp - one sequence further out.
// The same class has a second shape this repair does not reach: a FORWARD
// switch - to a sibling chain at equal reach, or to any chain that reaches
// further - can drop a member this node had already folded in, and nothing
// captures that, because the bound moves forwards rather than backwards.
// Read the capture below as covering the rewind, not every
// membership-dropping switch.
//
// Selection is not the place to close it: ranking branches by timestamp turns
// a recoverable loss into a permanent one, and a retirement watermark is
// path-dependent, so two nodes fed the same checkpoints in different orders
// pick different canonicals. What the group does instead is repair: the
// records a dropped bound un-covers can be pulled back from a peer that still
// holds them (see PendingFor and ReachableMemberInfos), which works until
// every peer has folded one more checkpoint past the window.
func (g *Group) settleCanonicalLocked() (err error) {
	defer func() { g.unsettled = err != nil }()
	// Walk forward from this node's anchor, not from the current canonical
	// checkpoint: a better sibling can arrive after a worse one was already
	// chosen, and every node must end up with the same answer regardless of
	// the order the two showed up in.
	best, ok := g.anchorCheckpointLocked()
	if !ok {
		return nil
	}
	best = g.furthestFromLocked(best)
	if best.ID == g.canonicalID {
		return nil
	}
	ctx := context.Background()
	tx, err := g.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("membership: begin canonical update: %w", err)
	}
	if err := setCanonicalTx(ctx, tx, g.groupID, best.ID); err != nil {
		_ = tx.Rollback()
		return err
	}
	// Retire with one checkpoint of lag: records covered by the newest
	// checkpoint stay until the following one lands, so a node that has to
	// re-verify the newest checkpoint still holds the records behind it.
	// Retired records move to history rather than vanish: they no longer
	// change membership, but they are the only account of who was a member
	// part-way through the window they sat in. History lives as long as the
	// chain does, and the chain is kept from its oldest founder-signed
	// checkpoint, so in practice neither is trimmed.
	var retireBefore int64
	for _, cp := range g.checkpoints {
		if cp.ID == best.Previous {
			retireBefore = cp.Timestamp
		}
	}
	if retireBefore > 0 {
		if err := retireRecordsThroughTx(ctx, tx, g.groupID, retireBefore); err != nil {
			_ = tx.Rollback()
			return err
		}
	}
	// What this node keeps is the chain from its OLDEST founder-signed
	// checkpoint still on the canonical chain up to the canonical one, plus
	// one sequence of lag for siblings. Two reasons, and both are
	// load-bearing:
	//
	//   - The chain must stay CONTIGUOUS. The forward walk steps by Previous,
	//     so a hole in the middle freezes the canonical checkpoint for ever
	//     and stops records being retired at all.
	//   - A joiner can only anchor on a founder-signed checkpoint: the invite
	//     pins the founder's key and nothing else, so that signature is the
	//     one thing a node with no group state can check. So every
	//     founder-signed checkpoint still on the canonical chain is kept, and
	//     retention starts from the OLDEST of them: that is what lets a group
	//     admit members while its founder is away. The cost is that a founder
	//     who never checkpoints again leaves the whole chain behind it in
	//     place.
	keepFrom := best.Sequence
	if best.Sequence > 0 {
		keepFrom = best.Sequence - 1
	}
	for _, cp := range g.checkpoints {
		if cp.Sequence < keepFrom && g.isFounderSignedLocked(cp) && g.onChainLocked(cp, best) {
			keepFrom = cp.Sequence
		}
	}
	var dropped []entmoot.RosterEntryID
	for id, cp := range g.checkpoints {
		if id == best.ID || cp.Sequence >= keepFrom {
			continue
		}
		if cp.Sequence+1 < best.Sequence {
			if err := deleteCheckpointTx(ctx, tx, id); err != nil {
				_ = tx.Rollback()
				return err
			}
			dropped = append(dropped, id)
		}
	}
	for id, cp := range g.checkpoints {
		if slices.Contains(dropped, cp.Previous) && !slices.Contains(dropped, id) {
			if err := storeWholeTx(ctx, tx, cp); err != nil {
				_ = tx.Rollback()
				return err
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("membership: commit canonical update: %w", err)
	}

	// Moving backwards in time un-covers records this node may already have
	// deleted, so remember the membership being left behind: those members
	// are the peers that can serve the records back. See the KNOWN GAP above
	// and ReachableMemberInfos.
	//
	// Merged, never replaced. The membership a second rewind leaves behind is
	// the branch the first one adopted, which by construction does not hold
	// what the first one lost - so overwriting would throw away the peers
	// that can still repair it. rewoundFrom keeps the highest bound this node
	// has moved back from, and the hint is dropped once the chain has reached
	// that point again, because then nothing is uncovered any more.
	//
	// The backwards test is belt and braces for correctness - the expiry
	// below would erase a forward capture on the same call - but it is not
	// pointless: without it every ordinary checkpoint would copy the whole
	// member set only to throw it away.
	if outgoing, ok := g.checkpoints[g.canonicalID]; ok && best.Timestamp < outgoing.Timestamp {
		if g.rewoundMembers == nil {
			g.rewoundMembers = make(map[entmoot.MemberID]entmoot.NodeInfo, len(outgoing.Members))
		}
		for _, info := range outgoing.Members {
			g.rewoundMembers[memberIDOf(info)] = cloneNodeInfo(info)
		}
		if outgoing.Timestamp > g.rewoundFrom {
			g.rewoundFrom = outgoing.Timestamp
		}
	}
	if g.rewoundFrom > 0 && best.Timestamp >= g.rewoundFrom {
		g.rewoundMembers, g.rewoundFrom = nil, 0
	}

	if g.canonicalID != best.ID {
		g.noticeAll = true
	}
	g.canonicalID = best.ID
	for _, id := range dropped {
		delete(g.checkpoints, id)
	}
	if retireBefore > 0 {
		var retired []Record
		for id, rec := range g.records {
			if rec.Timestamp <= retireBefore {
				retired = append(retired, rec)
				delete(g.records, id)
			}
		}
		g.retireLocked(retired)
	}
	g.reproject()
	return nil
}

// furthestFromLocked follows the chains that descend from root and returns the
// one that reaches furthest, ties broken by checkpointBeats so every node
// choosing between the same set of chains chooses the same one.
//
// It compares whole chains rather than picking the best child at each step.
// Stepping greedily meant a checkpoint arriving late for a sequence the group
// had already passed — which is exactly what a node coming back from a
// partition produces — could beat the sibling its successors were built on,
// and the walk then stopped there because nothing chained onto it. The
// canonical checkpoint moved BACKWARDS, and membership the later checkpoints
// carried was retired and gone.
//
// A branch that seals another policy than the founder has sealed since does not
// count, however far it reaches (see policyOverruledLocked).
func (g *Group) furthestFromLocked(root Checkpoint) Checkpoint {
	best := root
	for id, cp := range g.checkpoints {
		if cp.Previous != root.ID || id == root.ID {
			continue
		}
		reach := g.furthestFromLocked(cp)
		if g.policyOverruledLocked(cp, root) && !g.founderBuiltOnLocked(cp) {
			continue
		}
		if best.ID == root.ID && root.Sequence < reach.Sequence {
			best = reach
			continue
		}
		if reach.Sequence > best.Sequence {
			best = reach
			continue
		}
		if reach.Sequence == best.Sequence && checkpointBeats(reach, best) {
			best = reach
		}
	}
	return best
}

// anchorCheckpointLocked returns the checkpoint this node's chain starts from:
// the oldest one it still holds, ties broken the same way siblings are, so two
// nodes holding the same checkpoints choose the same anchor.
//
// It is deliberately NOT "the sequence-zero checkpoint". A node that has
// retired old checkpoints holds no sequence zero, and anchoring on one that is
// gone froze the canonical checkpoint permanently: nothing newer could be
// chosen and no records were ever retired again.
func (g *Group) anchorCheckpointLocked() (Checkpoint, bool) {
	var anchor Checkpoint
	found := false
	for _, cp := range g.checkpoints {
		if !found || cp.Sequence < anchor.Sequence ||
			(cp.Sequence == anchor.Sequence && checkpointBeats(cp, anchor)) {
			anchor = cp
			found = true
		}
	}
	return anchor, found
}

// isFounderSignedLocked reports whether the group's founder signed cp, which
// is the only signature a node holding no other group state can check.
func (g *Group) isFounderSignedLocked(cp Checkpoint) bool {
	return founderSigned(cp)
}

// onChainLocked reports whether cp is an ancestor of head along the Previous
// links this node still holds.
func (g *Group) onChainLocked(cp, head Checkpoint) bool {
	for {
		if head.ID == cp.ID {
			return true
		}
		previous, ok := g.checkpoints[head.Previous]
		if !ok {
			return false
		}
		head = previous
	}
}

// checkpointBeats decides between two checkpoints at the same sequence. Every
// node applies the same rule - a total order over (timestamp, signer, id) - so
// no negotiation is needed and arrival order cannot matter.
//
// The LATER timestamp wins. A checkpoint's timestamp is the coverage bound
// (see coveredBy), while retirement is irreversible: settleCanonicalLocked
// deletes the records behind the previous checkpoint. So a rule that let a
// sibling dated behind the current canonical win the sequence lost the
// membership those deleted records carried - a member that had properly
// joined vanished, with no adversary involved. At ONE SEQUENCE the bound now
// cannot move backwards. It is not monotone in general: the walk ranks
// branches by reach first, and settleCanonicalLocked documents that gap.
//
// A founder-signed checkpoint wins the tie at one timestamp, because it is
// the only kind a node holding no group state can adopt, and retention keeps
// every founder-signed checkpoint the chain reaches, so a joiner can still
// anchor. Demoting it below the bound has a cost, and it is deliberate: a
// checkpoint signer can now date a checkpoint 1ms later than the honest one
// and have it win, which excludes a record from nodes that have not received
// it. A member's record left out that way is lost on every node, as a record
// the signer never received would be (see the comment above
// windowProjection). A founder record is not: nodes that hold it refuse a
// checkpoint the founder did not sign that leaves it out, so an admin cannot
// erase its own demotion or removal, and that is visible divergence rather
// than a silent rewrite. Only authority holders can sign at all - but the old
// ordering had no such lever, and lost members without one.
func checkpointBeats(candidate, current Checkpoint) bool {
	if candidate.Timestamp != current.Timestamp {
		return candidate.Timestamp > current.Timestamp
	}
	if left, right := founderSigned(candidate), founderSigned(current); left != right {
		return left
	}
	return bytes.Compare(candidate.ID[:], current.ID[:]) < 0
}

// founderSigned reports whether a checkpoint's signer is the founder it names.
func founderSigned(cp Checkpoint) bool {
	signer, err := entmoot.ResolvedMemberID(cp.Signer)
	if err != nil {
		return false
	}
	founder, err := entmoot.ResolvedMemberID(cp.Founder)
	if err != nil || signer != founder {
		return false
	}
	return bytes.Equal(cp.Signer.EntmootPubKey, cp.Founder.EntmootPubKey)
}

// SignRecord fills in the actor, group and timestamp, signs, and applies. A
// timestamp the caller sets is the earliest the record may be dated.
func (g *Group) SignRecord(identity *keystore.Identity, rec Record) (Record, error) {
	if identity == nil {
		return Record{}, errors.New("membership: signing identity is required")
	}
	actor, err := identityInfo(identity)
	if err != nil {
		return Record{}, err
	}
	rec.Actor = actor
	rec.GroupID = g.groupID
	switch rec.Kind {
	case KindJoin, KindLeave:
		rec.Subject = actor
	}
	g.mu.RLock()
	// A record must land after everything this node already holds: after the
	// checkpoint, or it would be refused as stale, and after the newest record
	// too, so two writes made in the same millisecond keep the order they were
	// made in rather than being sorted by their ids.
	floor := g.checkpoints[g.canonicalID].Timestamp
	for _, held := range g.records {
		if held.Timestamp > floor {
			floor = held.Timestamp
		}
	}
	now := g.now().UnixMilli()
	g.mu.RUnlock()
	rec.Timestamp = max(rec.Timestamp, now, floor+1)
	signed, err := SignRecord(identity, rec)
	if err != nil {
		return Record{}, err
	}
	if _, err := g.Apply(signed); err != nil {
		return Record{}, err
	}
	return signed, nil
}

// SignCheckpoint folds the pending records into a new checkpoint. Without
// force it signs only once the policy's cadence is reached, so the common path
// is to call it every maintenance round and have it decline.
func (g *Group) SignCheckpoint(identity *keystore.Identity, force bool) (Checkpoint, bool, error) {
	return g.signCheckpoint(identity, 0, func(effective []Record, _ int64, cadence int) bool {
		if force {
			return true
		}
		return len(effective) > 0 && len(effective) >= cadence
	})
}

// SealDue reports the timestamp of the newest record outside the canonical
// checkpoint that takes authority away - it revokes an invite, closes an open
// group, or leaves an admin unable to administer - and whether there is one.
//
// Such a change is final against joins dated after it as soon as it applies,
// but not against a join dated before it: order is by the signer's own
// timestamp, which nothing bounds from below except a checkpoint. So a holder
// of a revoked invite, or of an invite from an admin since demoted, can sign a
// join dated just before the change and be admitted ahead of it on every node,
// until a checkpoint dated at or after the change exists. SealThrough signs
// that checkpoint.
func (g *Group) SealDue() (int64, bool) {
	g.mu.RLock()
	base := g.checkpoints[g.canonicalID]
	records := make([]Record, 0, len(g.records))
	for _, rec := range g.records {
		records = append(records, rec)
	}
	g.mu.RUnlock()
	_, _, reducedAt := project(base, records)
	return reducedAt, reducedAt != 0
}

// SealThrough signs a checkpoint folding exactly the pending records dated no
// later than through, when they include a change that takes authority away
// (see SealDue). Records dated later stay pending for the next checkpoint.
//
// Bounding the fold at the change, rather than at the newest record held, is
// deliberate: a checkpoint makes every record dated before it stale, so a
// record this node does not hold yet but a peer does is lost to the group,
// and that peer can no longer follow the chain. The caller decides when this
// node has pulled enough of what its peers hold to sign (see the daemon's
// maintenance round); this only keeps the window it vouches for as short as
// the change allows.
func (g *Group) SealThrough(identity *keystore.Identity, through int64) (Checkpoint, bool, error) {
	return g.signCheckpoint(identity, through, func(_ []Record, reducedAt int64, _ int) bool {
		return reducedAt != 0
	})
}

// signCheckpoint signs and applies a checkpoint over the pending records dated
// no later than through (every pending record when through is 0) when due
// says the fold calls for one.
func (g *Group) signCheckpoint(identity *keystore.Identity, through int64, due func(effective []Record, reducedAt int64, cadence int) bool) (Checkpoint, bool, error) {
	if identity == nil {
		return Checkpoint{}, false, errors.New("membership: signing identity is required")
	}
	signer, err := identityInfo(identity)
	if err != nil {
		return Checkpoint{}, false, err
	}
	signerID, err := entmoot.ResolvedMemberID(signer)
	if err != nil {
		return Checkpoint{}, false, err
	}
	if err := g.Settle(); err != nil {
		return Checkpoint{}, false, err
	}

	g.mu.Lock()
	base := g.checkpoints[g.canonicalID]
	// Signed against the base's OWN admin set, not the current projection: a
	// peer judges this checkpoint by its predecessor alone, so an admin the
	// base does not yet name would produce a checkpoint nobody else could
	// accept. Waiting one cadence is the price of a chain every node can
	// follow.
	if !stateFrom(base).CanAdminister(signerID) {
		g.mu.Unlock()
		return Checkpoint{}, false, fmt.Errorf("%w: %s may not sign a checkpoint for this group yet", ErrNotAuthorised, signerID.String())
	}
	// A bounded fold is dated at its bound, and must still advance past the
	// base.
	bound := through
	if through != 0 && bound <= base.Timestamp {
		bound = base.Timestamp + 1
	}
	records := make([]Record, 0, len(g.records))
	for _, rec := range g.records {
		if through == 0 || rec.Timestamp <= bound {
			records = append(records, rec)
		}
	}
	cadence := g.state.Policy.CheckpointEvery
	g.mu.Unlock()

	state, effective, reducedAt := project(base, records)
	if !due(effective, reducedAt, cadence) {
		return Checkpoint{}, false, nil
	}
	// The timestamp covers every record folded in, not only the ones that
	// changed the state. A record the checkpoint saw and judged ineffective is
	// accounted for too: leaving it uncovered would let it be replayed later,
	// once the context that made it ineffective has been retired.
	timestamp := base.Timestamp
	for _, rec := range records {
		if rec.Timestamp > timestamp {
			timestamp = rec.Timestamp
		}
	}
	if through != 0 {
		// The window a peer checks is everything up to the timestamp, so a
		// bounded fold claims exactly its bound.
		timestamp = bound
	}
	if timestamp <= base.Timestamp {
		timestamp = base.Timestamp + 1
	}
	body := state.Checkpoint(g.groupID, base.Sequence+1, base.ID, uint64(len(effective)), timestamp)
	if !state.IsFounder(signerID) {
		if dropped, banned := founderChange(base, body); dropped || banned {
			body.FounderDeparture = founderDeparture(base, effective, dropped, banned)
			if body.FounderDeparture == nil {
				return Checkpoint{}, false, fmt.Errorf("%w: the founder must sign this checkpoint: it moved to an identity that only became free after the last one", ErrNotAuthorised)
			}
		}
		// Also when the policy ends up as it was: a node that holds only an
		// earlier change of the window could not tell otherwise.
		body.FounderPolicy = founderPolicy(effective)
	}
	signed, err := SignCheckpoint(identity, signer, body)
	if err != nil {
		return Checkpoint{}, false, err
	}
	g.mu.RLock()
	overruled := g.policyOverruledLocked(signed, base)
	g.mu.RUnlock()
	if overruled {
		return Checkpoint{}, false, fmt.Errorf("%w: the founder has sealed another policy, and this node lacks the founder's record of it", ErrNotAuthorised)
	}
	if _, err := g.ApplyCheckpoint(signed); err != nil {
		return Checkpoint{}, false, err
	}
	// Signed from what was folded in, not from what the node holds by now: a
	// record can have arrived since, dated inside the window.
	if len(effective) > 0 {
		if err := g.signWindow(identity, signed.ID, effective); err != nil {
			g.mu.RLock()
			logger := g.logger
			g.mu.RUnlock()
			logger.Warn("membership window not signed with its checkpoint",
				slog.Uint64("sequence", signed.Sequence), slog.String("err", err.Error()))
		}
	}
	return signed, true, nil
}

func identityInfo(identity *keystore.Identity) (entmoot.NodeInfo, error) {
	memberID, err := entmoot.MemberIDFromPublicKey(identity.PublicKey)
	if err != nil {
		return entmoot.NodeInfo{}, err
	}
	peerID, err := entmoot.PeerIDFromPublicKey(identity.PublicKey)
	if err != nil {
		return entmoot.NodeInfo{}, err
	}
	return entmoot.NodeInfo{
		MemberID:      &memberID,
		PeerID:        peerID,
		EntmootPubKey: bytes.Clone(identity.PublicKey),
	}, nil
}

// retainLocked stores a verified checkpoint, which the group owns from then on.
// It shares the member entries that did not change with the one before it:
// every checkpoint lists every member, so copies of them would take more memory
// than all else a group holds.
func (g *Group) retainLocked(cp Checkpoint) {
	g.applied++
	shareMembers(g.checkpoints[cp.Previous], cp.Members)
	g.checkpoints[cp.ID] = cp
}

// recordCoveredLocked reports whether the canonical checkpoint already accounts
// for a record. It defers to the projection's rule so the store and the
// projection can never disagree about which records are inside a checkpoint.
func (g *Group) recordCoveredLocked(rec Record) bool {
	return coveredBy(g.checkpoints[g.canonicalID], rec)
}

func mustMemberID(info entmoot.NodeInfo) entmoot.MemberID {
	id, err := entmoot.ResolvedMemberID(info)
	if err != nil {
		return entmoot.MemberID{}
	}
	return id
}

// CheckInvite reports whether an invite still authorises its holder to read
// this group's membership. It is the pre-membership gate: a joiner has no
// member record yet, so the invite is the only credential it can present.
//
// The answer comes from the group's own signed state, not from a local
// ledger. That is what makes it the same answer on every node: an invite
// revoked by a record, exhausted by other joins, or signed by a demoted
// admin stops working everywhere, without any node having to be told.
func (g *Group) CheckInvite(invite entmoot.BootstrapCapability, atMS int64) error {
	if err := VerifyInviteSignature(invite); err != nil {
		return err
	}
	if invite.GroupID != g.groupID {
		return fmt.Errorf("%w: invite names another group", ErrInviteDenied)
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	if _, revoked := g.state.RevokedInvites[invite.Nonce]; revoked {
		return fmt.Errorf("%w: invite was revoked", ErrInviteDenied)
	}
	if err := InviteValidAt(invite, atMS); err != nil {
		return err
	}
	if g.state.InviteUses[invite.Nonce] >= invite.Uses() {
		return fmt.Errorf("%w: invite has no uses left", ErrInviteDenied)
	}
	authority := invite.SigningAuthority()
	authorityID, err := entmoot.ResolvedMemberID(authority)
	if err != nil {
		return fmt.Errorf("%w: invite issuer is incomplete", ErrInviteDenied)
	}
	if !g.state.CanAdminister(authorityID) {
		return fmt.Errorf("%w: invite issuer cannot administer this group", ErrInviteDenied)
	}
	if g.state.IsFounder(authorityID) {
		if !bytes.Equal(g.state.Founder.EntmootPubKey, authority.EntmootPubKey) {
			return fmt.Errorf("%w: invite issuer key does not match the founder", ErrInviteDenied)
		}
		return nil
	}
	member, ok := g.state.Members[authorityID]
	if !ok || !bytes.Equal(member.EntmootPubKey, authority.EntmootPubKey) {
		return fmt.Errorf("%w: invite issuer key does not match its member record", ErrInviteDenied)
	}
	return nil
}

// InviteUses reports how many identities the group's state records as having
// redeemed one invite. This is the count that decides admission, so an
// operator reading it sees what every other node sees.
func (g *Group) InviteUses(nonce [32]byte) int {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.state.InviteUses[nonce]
}

// IsInviteRevoked reports whether a signed record has withdrawn an invite.
func (g *Group) IsInviteRevoked(nonce [32]byte) bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	_, revoked := g.state.RevokedInvites[nonce]
	return revoked
}
