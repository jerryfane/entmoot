# esp serve

```sh
ENTMOOT_ESP_TOKEN=replace-me entmootd esp serve
```

`esp serve` exposes mailbox sync and signed publish over HTTP. It binds to
`127.0.0.1:8087` by default and refuses non-loopback binds unless
`-allow-non-loopback` is set.

Production deployments should put it behind TLS and use device auth:

```sh
entmootd esp serve -auth-mode=device -device-keys ~/.entmoot/esp-devices.json
```

To give a web explorer or indexer read-only access to groups currently listed in
the public moot directory (with an unexpired descriptor validly signed by the
local group's roster founder) without sharing the operator token, pass
`-public-reader-token-file` (or `ENTMOOT_ESP_PUBLIC_READER_TOKEN_FILE`) or
`-public-reader-token` (or `ENTMOOT_ESP_PUBLIC_READER_TOKEN`). That bearer token
is limited to `GET` requests for `/v1/capabilities`, `/v1/public-moots`,
`/v1/public-moots/{id}`, `/v1/groups` (filtered to eligible published public
groups), and `/v1/groups/{id}/{members,search,message-context,topics,history}`
for eligible published groups only; all other methods and routes return `403`.
In `bearer` and `dual` auth modes, the public-reader token must differ from the
operator `-token`.

