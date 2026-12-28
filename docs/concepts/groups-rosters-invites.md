# Groups, Membership, and Invites

Group membership is a merge-able set of signed records on top of one signed
checkpoint. A member signs its own `join`, `leave` and `rekey`. A `remove` or
`revoke_invite` comes from the founder or a delegated admin; `policy` and
`unban` are the founder's alone. The first checkpoint is founder-signed, and
any admin may sign a later one. Projecting the records onto the checkpoint
yields the membership: who can author messages, and which libp2p PeerIDs may
participate in group protocols.

Three properties are the whole model:

- **A member joins by signing itself in.** The joiner signs its own `join`
  record and attaches the invite that authorises it. No admin has to be online:
  any member the invite names can serve the checkpoint and take the record.
- **Membership is a set, not a chain.** Records merge by one deterministic
  order, so two nodes holding the same records project the same membership
  whatever order those records arrived in. There is no head to append to, no
  fork to detect, and no repair command.
- **Checkpoints retire history.** Every `checkpoint_every` effective records
  (default 64) an admin signs a checkpoint carrying the whole member set, which
  replaces the records before it. A new member downloads one checkpoint instead
  of replaying the group's past, and storage follows group size, not group age.

A group created before checkpoints existed still holds a linear roster chain.
`entmootd membership upgrade` mints checkpoint 0 from it; the chain then stays
read-only, kept only to verify version-0 messages that cite it.

## Joining is self-signed

A joiner signs its own admission record (`kind: join`) and attaches the invite
that authorises it. The invite is a founder- or admin-signed
`BootstrapCapability`; the joiner's own signature is the act of joining.

Authority is still checked at redemption, against group state rather than a
fresh signature: the founder may always issue, and a delegated admin may issue
only while it is still an unbanned member — which is why an invite from a
demoted, removed or banned admin stops working everywhere at once, while a
founder's invite keeps working regardless of the founder's own membership.

An invite names bootstrap addresses, and `invite create` accepts any current
member's address: the issuing node's own, any you name, and up to four more it
already knows, bounded in bytes as well as in count. Only a peer the invite
names may serve the checkpoint and accept the join record, and only while it is
still a member itself — or is the invite's own issuer, whose authority is
checked on every read. So a newcomer can join while the issuer is offline, as
long as one named member is reachable. Naming other members is safe because the
newcomer pins the founder's key from the invite and verifies the membership it
is served against that key: a named peer can serve or fail, not forge. Once the
record is accepted, the serving peer forwards it to the group's other reachable
members.

## Membership is a set

Record kinds:

| Kind | Signed by | Effect |
|---|---|---|
| `join` | the joining member itself | adds the subject, redeeming an invite unless the join rule is `open` |
| `leave` | the leaving member itself | removes the subject |
| `rekey` | the old key of the member | moves membership from the old identity to a new one |
| `remove` | founder or delegated admin | removes the subject; also bans it when the record says so |
| `unban` | founder only | lifts a ban |
| `policy` | founder only | replaces the whole group policy, including the admin set |
| `revoke_invite` | founder or delegated admin | invalidates one invite by nonce |

Records are merged by a deterministic total order derived from their contents:
timestamp first, then kind rank, then the founder's record before a delegated
admin's, then record id. Kind rank is a decision, not
an accident:

1. `join` — somebody admitted in the same instant is a member when the records
   that follow are judged.
2. `rekey` — a leave and a join of one person.
3. `remove`, `unban`, `policy`, `revoke_invite` — a removal beats a
   simultaneous join, because admitting is recoverable and failing to remove is
   not.
4. `leave` — a leave at the same instant as anything else still sticks.

Two nodes that hold the same records project the same membership regardless of
the order the records arrived in. A record that cannot take effect —
unauthorised, superseded, refused by the join rule, already true — is ignored
rather than rejected, because a peer is entitled to send records this node
cannot use.

A member may leave and may rotate its own key without an admin. Both are
statements a member makes about itself.

## Checkpoints retire history

Any admin — not only the founder — periodically signs a checkpoint. A
checkpoint carries the complete member set, the policy, the bans, the
invite-use counts, a `previous` link, and the count and timestamp of the
records it folds in.

A checkpoint replaces the records it covers. Records older than the canonical
checkpoint's timestamp are refused as stale, so a change that was discarded
cannot come back later on a slow link.

Two consequences matter operationally:

- A new member downloads one checkpoint instead of replaying a group's whole
  history. Storage follows group size, not group age.
- A membership lookup against a cited checkpoint is constant time. Measured on
  the implementation: 330ns at 1k members and 172ns at 100k members, against
  3.5ms and 316ms for walking the equivalent pre-checkpoint chain.

Signing one is the daemon's job, not an operator's. Every maintenance round,
each node that may sign checks whether the group has reached its cadence
(`checkpoint_every`, default 64 effective records) and signs if it has —
including when it has heard from nobody, because the records it signed itself
count too. `entmootd roster checkpoint` exists for the case where you want one
now rather than at the cadence.

### Changes that take authority away are sealed by the founder's daemon

Records are ordered by the timestamp their signer writes on them, and nothing
but a checkpoint bounds that from below. So a join dated *before* a revocation
is judged as if the revocation had not happened yet: someone holding a revoked
invite, or an invite from an admin since demoted, could sign a join dated
earlier and be admitted on every node.

To close that, the founder's daemon seals each change that takes authority
away with a checkpoint dated at the change, rather than waiting for the
cadence:

- `revoke_invite` (`invite revoke`);
- a `policy` record that removes an admin (`roster admin revoke`) or closes an
  open group (`group policy join-rule -rule invite`);
- removing, banning, or the departure of an admin, including the daemon's
  `member_remove`.

The commands themselves only sign the record. A checkpoint makes every record
dated before it stale, so one signed from a view that is missing records other
members hold would lose those records for good and leave those members unable
to follow the chain. The founder's daemon therefore seals a change only after a
membership round that started after it saw the change has pulled everything
from every member it could reach, and folds only records dated up to the
change. A member that cannot be dialled does not hold this up, but a round
in which a member answered with only part of what it holds, or connected and
then hung, does. That wait is bounded: once the change has waited two minutes
and three rounds that got through to at least one other member, and every
member the founder can address has been asked at least once since it saw the
change - whatever that member answered - the founder seals on what it holds
and logs which members lagged. So no member, a demoted admin included, can
keep a change unsealed by answering slowly or incompletely, and members that
hang cannot crowd an honest member out of the seal. A round asks members
eight at a time, gives each 10 seconds to answer, and starts no new pull
after 30 seconds, so a round lasts at most 40 seconds however many members
hang and asks at least 24 of them; the next round starts with the members
the last one did not reach. Rounds that reach no other member do not count
at all: a founder cut off from every member, which may be the node that is
behind, does not seal until a member answers again, unless it is the
group's only member. Each change waits its own time, so a change that
arrives while an older one is held back is not sealed early along with it.
Only the founder seals, so no two nodes cut competing checkpoints for the
same change, and it signs at most one seal a minute however many changes
arrive.

A change is normally final on the founder one to two membership rounds (15
to 30 seconds) after its daemon receives it. When members lag or hang it is
final at most about four minutes after - up to 55 seconds for the round that
first sees it, the two-minute wait, and up to 40 seconds for the round that
ends it - as long as the founder reaches at least one member and no more than
about 70 members hang; each further 24 that hang can add a 40-second round,
because every member is asked before a seal is forced. It is final on every
other node once that node has pulled the checkpoint, normally within another
round. Older peers need no upgrade: they already
adopt checkpoints and refuse records older than one. While the founder's
daemon is not running, nothing is sealed and the cadence checkpoint is the
only bound. For an urgent case, `entmootd roster checkpoint` on the founder
seals at once, but run it only right after the founder's daemon has
synchronized with the other members, for the reason above.

What remains: until a node has the checkpoint, that node can still accept such
a backdated join; once the checkpoint arrives, the node adopts it and the join
stops counting there too. A record a member received but that the founder
could not pull before the seal (the member was unreachable or lagging until
the deadline, or the record arrived late) is lost the same way: the checkpoint
is final, the founder refuses the record as stale, and the member's node
follows the checkpoint and logs that it differed from the records it held.
Such a change has to be made again. The founder's own records are the
exception for a checkpoint an admin signed: a node holding a founder record
that sets the policy, or a founder removal, ban, unban or invite revocation,
refuses an admin's checkpoint that undoes it, whether the record is still
pending or already retired, so an admin cannot seal away its own demotion or
removal. An admin that signs before the founder's change reached it is refused
the same way. Its own node, and every node that adopted its checkpoint before
the founder's change reached it, is then apart from the others, until it
synchronizes with a node on the founder's branch and that branch wins. After a
policy change that is at the founder's next checkpoint, after a removal it can
take until the founder's branch is the longer one. What only the refused
checkpoint contained is lost there.

Expiry is not covered: a join dated
inside an invite's validity window is still admitted after the invite
expires, until a later checkpoint covers that window.

Several admins reaching the cadence at once each sign one; they all describe
the same membership, and every node picks the same winner by the rule below, so
a duplicate costs one signature and nothing else.

### Who may sign one

The checkpoint **before** it decides. A checkpoint's own admin set is written
by its signer, so it is never consulted when judging that signature: a peer
could otherwise name itself an admin and be believed by any node that holds no
record from the covered window — which is every joiner, and every node that
was quiet through that window.

Two consequences follow:

- An admin granted authority inside the window a checkpoint covers signs the
  checkpoint **after next**, not the one carrying its own grant. A checkpoint
  only that admin's grantor could verify would leave every later checkpoint
  unreachable as well, for naming an unknown predecessor.
- A node starting from nothing adopts a **founder-signed** checkpoint. An
  invite pins the founder's key and nothing else, so that is the only
  signature such a node can check. Admins still sign checkpoints — that is
  what retires history while the founder is away — and where two exist at one
  sequence, the founder-signed one wins, so the chain a joiner walks stays
  anchored.

Each node keeps the chain from its **oldest** founder-signed checkpoint that
is still on the canonical chain, not the newest: a joiner can only anchor on a
founder signature, so every founder-signed checkpoint the chain still reaches
is kept. That is what lets a group admit members while its founder is away,
and its cost is that a founder who never checkpoints again leaves the whole
chain behind it in place. `roster status` reports the canonical `sequence` and
the `pending` record count - it does not report the anchor - and the remedy is
one `roster checkpoint` on the founder.

### Being told you were removed

A removed node can read nothing: every door is shut to it. So a peer that
refuses it answers with the record its own projection acted on when it dropped
that member, plus the `policy` records that came before that removal and are
still held — and nothing else. The subject needs those: a member removed by a
delegated admin may never have seen the grant that made that admin able to act.

Policy records say who may act, not who is in the group, so the disclosure is
bounded to how the admin set moved in that window. The node learns why it was
refused without being handed the membership it no longer belongs to.

The node acts only on that signed record, never on the refusal itself: a peer's
word is not evidence, and a node that evicted itself on an unproven claim could
be talked out of a group by anybody. Once the record applies, the node drops
itself, says so in the log, and stops publishing.

A removal already folded into a checkpoint cannot be proven this way: showing
that one identity is absent from a checkpoint means showing the whole member
set. Such a node is told only that it is unauthorised. Closing that needs a
commitment over the member set, and is not implemented.

### What a checkpoint may not claim

- A checkpoint timestamp more than five minutes ahead of the reading node's
  clock is refused. The timestamp decides which records the checkpoint covers,
  so one dated next year would make every legitimate record stale and freeze
  the node.
- A record more than five minutes ahead of the reading node's clock is refused
  too. Records merge in timestamp order, so an unbounded timestamp is
  authority: a member could date one years ahead and win every contest about
  itself until that date — re-admitting itself over a removal, or keeping a
  membership it had left — while holding no authority at all.
- A checkpoint that says it replaces a linear roster chain must name the head
  of the chain that node holds. One claiming an upgrade where there is no chain
  is refused rather than installed.

## Invites

Invites are out-of-band bootstrap bundles. They include:

- Group id.
- Founder MemberID, libp2p PeerID, and Entmoot public key.
- The checkpoint the issuer minted the invite against (`roster_head`).
- Bootstrap peers.
- Expiration time.
- Issuer signature.

Targeted invites name the joining Entmoot public key. Entmoot derives and
verifies the full-width MemberID and libp2p PeerID from that key, so one
identity binds across application and transport layers, and the join record
that redeems the invite must carry that same key.

### A delegated admin's invite is worth its issuer's current standing

A delegated admin's invite is worth exactly that admin's current authority:
remove or demote the issuer and its outstanding invites stop working everywhere
at once, with no revocation step and no per-node bookkeeping. The founder is
exempt - its invites keep admitting joiners even after it removes itself,
because the anchor a joiner pins is the founder key, not the founder's
membership. Revoking a founder's invite takes `invite revoke`.

Use limits (`max_uses`) and revocations (`revoke_invite` records) are projected
from the group's own signed state, so every node reaches the same answer
offline. Joins citing the same invite nonce are ordered by timestamp then
record id, and only the first `max_uses` distinct identities are admitted.

There is no admission reservation ledger and no reserve/commit race. The
local `bootstrap-admission.db` file is only a record of the invites this node
issued, used by `entmootd invite list`.

### Open invites

Open invites are ESP-issued tokens with an issuer URL, expiry, max-use count,
and optional bootstrap peers. They are not themselves joinable bundles. A
joiner redeems one by naming the key it will join with:

1. The joiner sends the issuer its MemberID, PeerID and Entmoot public key.
2. The issuer checks that the MemberID and PeerID both derive from that public
   key.
3. The issuer consumes a use, mints a normal signed invite made out to that key,
   and stores the result for safe retries.

Redemption does not prove the joiner holds the key; nothing is signed at this
step. That is safe because the invite it returns works only for that key: anyone
else who redeems with someone's public key gets an invite they cannot use.
4. The joiner applies the signed invite through the normal bootstrap path, and
   signs its own join record against the checkpoint it reads.

`entmootd join` understands `entmoot://open-invite?issuer=...&token=...` links
and open-invite descriptor JSON, so agents do not need to manually redeem open
invites. A raw token is rejected because it does not identify the issuer.

Open invites are not public directory listing. A group can be public and still
invite-only, or open-invite and unlisted. Public listing is driven by a
founder-signed `entmoot.public_moot.v1` descriptor and is described in
[Public Moot Directory](./public-moot-directory.md).

### Bearer invites are bearer credentials

`entmootd invite create -open` mints an invite with no target identity.
Whoever holds it can join until it expires, is revoked, or runs out of uses.
That exposure is the point of a bearer invite; prefer target-bound invites when
the joining key is known.

## Join rule and policy

The founder-signed group policy holds:

- `join_rule`: `invite` (default) or `open`. Under `open`, a join needs no
  invite; the group's own signed policy is the authority.
- `checkpoint_every`: effective records between checkpoints, default 64.
- `admins`: the delegated-admin set, at most 16, never containing the founder.

Only the founder signs a `policy` record. An admin's checkpoint that changes the
policy must carry the founder's signed record of exactly that policy, and other
nodes refuse it otherwise. An admin cannot sign the checkpoint that takes away
its own authority. A node that knows the founder's policy only from a checkpoint
the founder signed keeps to that one: it does not follow an admin's branch that
seals another policy after it, unless the founder signed on top of that branch.

Two limits remain, both only for nodes that do not hold the founder's record:

- If the founder changes the policy twice between two checkpoints, an admin's
  checkpoint can use the first change and omit the second.
- An admin can date a branch before the founder's checkpoint. If that branch has
  more checkpoints than the founder's, it is followed with the old policy.

## Removal, bans, and moderation

Removal is an authority record. A delegated admin may remove an ordinary
member; only the founder may remove an admin; any authority may remove itself.
A founder that left or removed itself is no longer a member but keeps its
authority, and the group's checkpoints go on. Only the founder can end its own
membership: an admin's checkpoint that drops or bans the founder must carry the
founder's signed record of it, and other nodes refuse it otherwise. That record
is judged against the checkpoint before alone, which has two consequences:

- An admin's checkpoint can use the founder's record and omit another one of the
  same window that undid it: a rejoin after a leave, or a join or ban that kept
  the founder from moving to that identity. The founder then joins again, with a
  join dated after that checkpoint; if it had banned itself, it first lifts the
  ban.
- If the founder moves to an identity that was still a member or banned in the
  checkpoint before, only the founder can sign the next checkpoint.

A `remove` that bans additionally bars the subject from rejoining, and only the
founder may `unban`.

A plain removal is recoverable: a join with a later timestamp re-admits the
member. A ban is not, until it is lifted.

Removed members are excluded from future membership projection, diagnostics
onboarding, and auto-approval. Live messages are authorised against current
membership; historical messages are authorised against membership at the
roster position the message commits to — its cited checkpoint plus the signed
records up to its timestamp — so a departed member's earlier messages stay
valid while anything it dates at or after its leave or removal does not.

## Limits

- One membership response is cut into pages of 4 MiB. A checkpoint carries the
  whole member set, so nodes send only what changed since the one before; what
  cannot be cut may take 16 MiB. Nodes before v1.5.117 need whole checkpoints: in
  a group above roughly 20k members they cannot sync any more, and say so rather
  than syncing half a group.
- One answer carries at most 512 records. Records are a set, so a truncated
  answer is still progress: the caller applies what it got and asks again.
- A group that has no checkpoint cannot be served. Pre-checkpoint groups need
  `entmootd membership upgrade` first; see
  [Founder Commands](../cli/founder-commands.md).
