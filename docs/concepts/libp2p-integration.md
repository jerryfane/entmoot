# libp2p Integration

Entmoot owns one integrated libp2p host per running data root.

The `serve` process:

- Derives the libp2p PeerID from the persisted Entmoot Ed25519 identity.
- Listens directly or reserves addresses through configured Circuit Relay v2
  peers, according to the selected connectivity profile.
- Uses signed, membership-bound discovery hints instead of a public peer
  registry.
- Delivers live messages through authorized GossipSub envelopes.
- Synchronizes membership and history through bounded libp2p streams.
- Exposes local control operations over an Entmoot Unix socket.

Entmoot stream protocols:

| Protocol | Purpose |
|---|---|
| `/entmoot/membership/1` | Serves checkpoints, plus the membership records a caller does not already hold. A member reads it under its membership; a joiner reads it with an invite, because it must see a checkpoint before it can sign itself in. |
| `/entmoot/membership-push/1` | Accepts one signed membership record. A joiner delivers its own join this way, and a member propagates a change immediately instead of waiting for the next pull. |
| `/entmoot/history/2` | Bounded, resumable message history synchronization, plus the newest messages under a set of topic patterns (mode `recent`). |
| `/entmoot/feed/1` | Live messages under a set of topic patterns, for a member that does not want the whole group. Members-only. |
| `/entmoot/peer-records/1` | Serves the signed peer records this node holds for other members. Members-only, never a bootstrap target. |

A membership caller sends the checkpoint id and sequence it projects from, plus
a cursor into the group's record order (timestamp, then record id); the server
answers with the checkpoints and records that follow, oldest first, and the
cursor to continue from. The answer is computed from live state, so there is no
paging snapshot to hold open: partial progress is always safe, and one pull
pages until the peer has nothing more, up to 32 times.

The cursor is why a node with a real backlog converges. Naming the record ids
it already held instead overran the request frame at a few hundred records,
and a truncated list made the server re-serve records the caller already had,
round after round, without ever reaching the ones it lacked.

A node that accepts a pushed record forwards it once to the group's other
reachable members, which is enough for a join to reach members the joiner
never contacted.

A member that watches only part of a large group, such as a game client that
needs the map cells around it, opens `/entmoot/feed/1` on a node instead of
subscribing to the group's GossipSub topic. It sends one JSON line,
`{"version":1,"group_id":G,"topics":[...]}`, with 1 to 64 MQTT-style patterns
(`+` one segment, a trailing `#` any number), and may send another at any time
to replace them; the node applies at most one a second. The node answers each
with `{"version":1,"ok":true}`, or `{"error":...}` and closes, then sends one
`{"message":<signed message>}` line for each live message it accepts whose
topics match, as it accepts it. A client that falls behind loses the oldest of
256 queued messages and is told `{"dropped":N}`. To fill a gap, after
connecting or after a drop, it asks `/entmoot/history/2` for mode `recent` with
the same `topics` (the whole request at most 20 KiB) and a `limit` up to 256
(default 64): the newest matching messages, oldest first. Patterns that match
many messages are searched among the group's newest 16,384 messages only.
`has_more` says the node stopped looking before it had `limit` messages:
that search stopped short, or the answer reached the 384 KiB size cap. A
client that wants older matches then pages history instead. An answer of
`limit` messages without `has_more` says nothing about older ones.
A peer may hold 4 feeds per group on a node. The client still publishes on
the group topic; nodes accept and relay a message from a peer that is not
subscribed exactly as from one that is.

Application authorization remains separate from secure transport. A valid
libp2p connection is not group membership; the remote PeerID must bind to a
current member key before it can participate.

No Pilot daemon, Pilot socket, TURN allocation, or external Pilot registry is
part of the current runtime.
