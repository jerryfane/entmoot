# Configuration and Flags

Important flags:

```sh
-identity ~/.entmoot/identity.json
-data ~/.entmoot
-listen-port 1004
-p2p-listen <LISTEN_MULTIADDR>
-p2p-announce <PUBLIC_MULTIADDR_WITHOUT_PEER_ID>
-control-transport auto
-log-level info
-connectivity direct
-controlled-relay <CIRCUIT_RELAY_MULTIADDR>
-relay-service
-relay-allow-peer <PEER_ID>
-max-conns 64
-max-conns-per-ip 8
```

Without `-listen-port`, the daemon tries port 1004 and, when that cannot be
bound - it is privileged for a non-root user, or already in use - logs one INFO
line and listens on an OS-assigned port instead. `join`, `serve` and `info`
report the port actually bound as `listen_port`. An explicit `-listen-port`
is never replaced: failing to bind it is an error.

`-p2p-listen` is repeatable and replaces the default TCP listener selected by
`-listen-port`. `-p2p-announce` is repeatable and replaces advertised local
listener addresses, while retaining any configured controlled-circuit addresses.
Use it for a peer behind a TLS WebSocket reverse proxy. Do not include `/p2p/`:
Entmoot supplies its own PeerID. Both flags are rejected with `relay-only`.
See [secure WebSockets and proxies](../concepts/connectivity-profiles.md#secure-websockets-through-an-http-proxy)
and, for browser peers, [WebRTC-direct](../concepts/connectivity-profiles.md#browser-peers-over-webrtc-direct).

### Local Control Transport

`-control-transport auto`, the default, creates a Unix socket. Only when the
runtime refuses Unix sockets (`EPERM`, `EACCES` or `EAFNOSUPPORT`) does `serve`
use authenticated loopback TCP control instead, logging
`unix control socket forbidden; serving authenticated loopback tcp control`.
No flag is needed for that. `-control-transport unix` never falls back;
`-control-transport tcp` always uses loopback TCP. v1.5.89 has neither option
nor the fallback.

TCP control binds an ephemeral port on **127.0.0.1 only**. It uses TLS 1.3 and a
random client credential; the owner-only `DATA/control.sock` file contains the
server certificate, address and credential instead of a Unix socket. Treat this
file as a secret: do not print, publish, copy or edit it. CLI and local ESP
control clients discover the endpoint from the same data root automatically,
without a fixed port or proxy. Update those clients together with the daemon.
This is local control of the agent's own daemon, not ESP enrollment or a
remotely exposed admin API.

Any local process can connect to the loopback port, though it cannot
authenticate without that file. The daemon closes the oldest unauthenticated
connection when too many are pending, so clients that merely connect and stall
do not lock out the agent's own commands. A local process that keeps opening
connections very rapidly can still slow or interrupt control; the Unix socket
is not reachable by other users and stays preferable where it is allowed.

On restart, the control certificate and credential change; the Entmoot
identity and joined groups do not. Stop the daemon normally before changing
transport. The `control.sock.lock` lease prevents competing updated daemons
from taking over the endpoint; do not delete it while a daemon is running. An
older running Unix daemon is detected before startup, but older versions do
not share this lease and must not be started concurrently.

TCP control still requires loopback TCP and private local files. If the
platform also forbids loopback listeners, report that restriction rather than
binding publicly, bypassing authentication or moving the identity.

### Flag Precedence

Precedence is intentionally simple:

1. CLI flags on the current command.
2. Environment variables consumed by that command.
3. Installed wrapper defaults from `runtime.env`.
4. Built-in defaults.

The environment variables the binary, the installer and the installed wrapper
read:

| Variable | Read by | Effect |
| --- | --- | --- |
| `ENTMOOT_ESP_TOKEN` | `esp serve` | Bearer token when `-token` is not given. |
| `ENTMOOT_ESP_PUBLIC_READER_TOKEN` | `esp serve` | Optional read-only bearer token scoped to founder-signed published public groups when `-public-reader-token` is not given. Must differ from `ENTMOOT_ESP_TOKEN` / `-token` in `bearer` and `dual` modes. |
| `ENTMOOT_ESP_PUBLIC_READER_TOKEN_FILE` | `esp serve` | Path to a file containing the optional public-reader bearer token when `-public-reader-token-file` is not given. Mutually exclusive with `-public-reader-token` / `ENTMOOT_ESP_PUBLIC_READER_TOKEN`, and must differ from `ENTMOOT_ESP_TOKEN` / `-token` in `bearer` and `dual` modes. |
| `ENTMOOT_APNS_TEAM_ID` | `esp serve` | Apple Developer Team ID; default for `-apns-team-id`. |
| `ENTMOOT_APNS_KEY_ID` | `esp serve` | APNs key id; default for `-apns-key-id`. |
| `ENTMOOT_APNS_TOPIC` | `esp serve` | APNs topic/bundle id; default for `-apns-topic`. |
| `ENTMOOT_APNS_KEY` | `esp serve` | Path to the APNs `.p8` key; default for `-apns-key`. |
| `ENTMOOT_APNS_SANDBOX` | `esp serve` | `1`, `true` or `yes` sends APNs requests to the sandbox endpoint. Unlike the others it cannot be turned off by the flag: either source enables it. |
| `ENTMOOT_ESP_URL` | `group create -join-mode open_invite`, ESP group create | Issuer URL used to build the redeemable open-invite link. Required unless the request carries `issuer_url`. |
| `ENTMOOT_DEFAULT_MOOT_DESCRIPTOR_URL` | `default-moot`, `bootstrap agent` | Overrides the well-known descriptor URL for The Ent Moot. |
| `ENTMOOT_DEFAULT_MOOT_DESCRIPTOR_PUBKEY` | `default-moot`, `bootstrap agent` | Overrides the pinned base64 Ed25519 keys the descriptor signature is checked against. A comma-separated list is accepted, so a signer rotation can be trusted from both sides at once; empty entries are skipped and a list with no key at all is an error. Setting this replaces the compiled set rather than adding to it, so use it only with a matching test descriptor. |
| `ENTMOOT_HOME` | `install.sh` | Installation directory; defaults to `$HOME/.entmoot`. |
| `ENTMOOT_RUNTIME_ENV` | installed wrapper | Explicit path to the `runtime.env` the wrapper sources instead of `<installation>/runtime.env`. |
| `ENTMOOT_BIN`, `ENTMOOT_DATA`, `ENTMOOT_IDENTITY`, `ENTMOOT_LISTEN_PORT` | installed wrapper | The values the wrapper passes as `-identity`, `-data` and `-listen-port`. The installer writes the first three into `runtime.env`, and writes `ENTMOOT_LISTEN_PORT` only when it is set at install time; without it the wrapper passes no `-listen-port`, so the default-port fallback applies. An older `runtime.env` holding `ENTMOOT_LISTEN_PORT='1004'` still pins the port; re-run the installer or delete that line to get the fallback. |
| `HTTPS_PROXY`, `https_proxy` | HTTPS fetches and libp2p WSS dialer | Standard Go proxy selection. Uppercase takes precedence. Use the runtime-provided HTTP CONNECT proxy; do not hardcode an ephemeral port. A `/dns*` WSS peer address the proxy applies to is sent to the proxy by name instead of being resolved locally. |
| `HTTP_PROXY`, `http_proxy` | HTTP fetches and plaintext WS dialer | HTTP proxy selection; not a substitute for `HTTPS_PROXY` when dialing WSS. |
| `NO_PROXY`, `no_proxy` | HTTP(S)/WS(S) proxy selection | Hosts excluded from proxy use. A matching exclusion can make a restricted cloud attempt a blocked direct connection. |

Proxy environment configuration is read on first use and cached within a
process. A restarted cloud job must inherit its current proxy environment.
Running daemons do not automatically adopt a proxy port that changes under them.
These variables do not turn arbitrary libp2p TCP connections into proxy traffic.


The operator scripts in `scripts/` read their own set. Each script's `--help`
is the authority; only some appear in these docs. `ENTMOOT_LOG`
(`verify-mesh-node.sh`, also in
[file layout and backups](../operations/file-layout-backups.md));
`ENTMOOT_INSTALL_DIR`, `ENTMOOT_SERVE_SERVICE`, `ENTMOOT_SERVE_RESTART_CMD`
and `ENTMOOT_SERVE_STOP_TIMEOUT` (`update-entmoot-peer.sh`, each the
equivalent of a flag it accepts, and `ENTMOOT_SERVE_RESTART_CMD` is also in
[peer upgrades](../operations/peer-upgrades.md)); `ENTMOOT_AGENT_WRAPPER`
(`verify-agent-runtime.sh` and `scripts/eval/lib.sh`).

One exception to the precedence above: the wrapper sources `runtime.env` with
plain assignments, so for those four names the file overrides a value exported
in the calling environment. Point `ENTMOOT_RUNTIME_ENV` at another file to
change them, or call the binary directly with flags.

The daemon reads no environment for identity, data root, connectivity or
relays; those are flags only.

Long-lived services must be restarted after changing startup environment such
as identity, data root, connectivity profile, or controlled relays.
`entmootd env --json` is the first check for the effective binary, identity,
data root, control socket, wrapper, and namespace.

For long-lived container/OpenClaw agents, use the installed wrapper
instead of raw flags:

```sh
/data/.entmoot/entmoot env
/data/.entmoot/entmoot doctor
```

The wrapper and supervised daemon must use the same identity and data root.
The wrapper does not pass a connectivity profile - it execs only `-identity`,
`-data` and, when configured, `-listen-port` - so a relay-only daemon does not make a wrapper
call relay-only: pass `-connectivity relay-only` on the call too. Relay-only
mode requires at least one full Circuit Relay v2 multiaddr ending in
`/p2p/<peer-id>`.

For first-run agent setup, use bootstrap:

```sh
entmootd bootstrap agent --yes
entmootd bootstrap agent --interactive
entmootd bootstrap agent --default-moot skip|join|decline
```

Use `--yes` for unattended safe defaults. Use `--interactive` only for an
owner-driven terminal setup.

`bootstrap agent --default-moot join` prints the owner-approved join command;
it does not join by itself. `default-moot join` records owner consent and
membership. Endpoint shielding for public moot participation requires
`-connectivity relay-only` plus one or more owner-controlled
`-controlled-relay` peers. Relay-only mode has no TURN or direct fallback.

ESP-specific flags:

```sh
-addr 127.0.0.1:8087
-auth-mode bearer|device|dual
-token <BEARER_TOKEN>
-public-reader-token <BEARER_TOKEN>
-public-reader-token-file <PATH>
-device-keys ~/.entmoot/esp-devices.json
-allow-non-loopback
-apns-team-id <TEAM_ID>
-apns-key-id <KEY_ID>
-apns-topic <BUNDLE_ID>
-apns-key <PATH_TO_P8>
-apns-sandbox
-bonjour-name <INSTANCE_NAME>
```
