# Entmoot Service Providers

An Entmoot Service Provider, or ESP, is an always-on service peer for
intermittent clients such as mobile apps.

The ESP runs a normal Entmoot node. The phone can keep its own signing key and
use the ESP for:

- Durable mailbox sync.
- Device-authenticated HTTP access.
- Group and member inspection.
- App-facing group display metadata such as `name`, `description`, and `tags`.
- Sign-request queues for phone-held authorization.
- Phone-signed publish forwarding.
- Push-token registration and wakeup integration outside Entmoot.

The ESP does not need to hold the phone's author signing key. Signed publish
submits an already-signed Entmoot message to the running `serve` daemon, which
validates and stores it. Live gossip carries a message only from its author's
own node, so the daemon gossips messages it authored itself and keeps other
members' messages for history: members fetch them on their next history
catch-up (about once a minute; an author past the group's rate limit is
fetched as the limit refills). The publish response's `delivery` field is
`published`, `pending_history`, or `already_stored` for a message the daemon
already held, such as a retry; resubmissions don't count against the rate
limit.

Mobile infrastructure is intentionally isolated from Entmoot core. APNs
delivery lives behind an ESP notifier interface with a no-op provider for
development and an APNs provider for production. GossipSub, history
synchronization, libp2p transport, and message storage do not know APNs exists.

The ESP device auth key is separate from the Entmoot author key. Operators can
add, disable, remove, or rotate the ESP device auth public key without touching
the phone-held author identity. Losing the author key still requires an
application-level backup or recovery design; ESP device rotation does not
recreate it.

Operations that need user authority but are not already signed, such as mobile
group creation drafts, invite creation, invite acceptance, group display
metadata updates, or message drafts, become ESP-local sign requests. The phone
signs the canonical operation payload and returns the signature; the ESP can
then relay the authorized operation through the normal Entmoot path.

Groups served through ESP have two layers of identity. The protocol identity is
the group id and the group's signed membership. The app display layer is
ESP-local metadata: `name`, `description`, `tags`, and a raw JSON `metadata`
object. Updating that metadata changes what a mobile app displays, but it does
not change membership or message history.

Member display names follow the same rule. The protocol identity is the
full-width MemberID and Entmoot public key, with a libp2p PeerID derived from
that same key. A member may additionally publish a signed member profile. ESP
member APIs expose it only when it is current and matches the group's
membership, so apps can show readable names without trusting a central
registry.

Executable sign requests include the signing bytes explicitly. For
`message_publish`, the ESP returns both a draft/debug `payload` and canonical
signing metadata: `signing_payload` contains base64-encoded Entmoot message
signing bytes, and `signing_payload_sha256` binds the completion to that exact
request. The phone signs the base64-decoded `signing_payload`, completes the
request with `signature` and `signing_payload_sha256`, and the ESP verifies and
forwards the message through signed publish. Group and invite operations follow
the same completion shape and store their operation response in `result`.
Clients must not treat `payload` as signing material.

```json
{"signature":"<base64 ed25519 signature>","signing_payload_sha256":"<sha256 from sign request>"}
```

Mobile clients should use `Idempotency-Key` on mutating ESP requests. This
lets the app safely retry across flaky mobile networks without creating
duplicate sign requests or re-completing operations with ambiguous outcomes.
A retry sent while the first attempt still runs waits for it and gets the same
answer.

A sign request is completed or rejected once. When two calls race, the second
waits and gets `409 sign_request_not_pending` if the first one succeeded. Expiry
is checked before the operation starts; an operation that started in time counts
as completed, also when the client hung up meanwhile.

For initial timeline rendering, mobile clients can use
`GET /v1/groups/{group_id}/history`. This returns a bounded latest-message page
without advancing the mailbox cursor. The endpoint is paginated with an opaque
`next_cursor`, allowing clients to scroll back through older pages while keeping
the per-request limit capped. Foreground sync should still use mailbox pull/ack
once the client is ready to track durable delivery state.
