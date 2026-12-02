# A kept client key, an introduction, and the 2.0 ALPNs (0.37)

Status: implemented in jobs-iroh 0.37 (ticket #2), on `amber-store/core`
v0.12.0, `go-iroh` v0.5.1 and `transport-iroh` v0.4.1 (unchanged — Go builds
one version of each module for the whole program, the one this `go.mod` asks
for). The frame of §3 is a wire contract shared with gateways.

## 1. Why

A *gateway* is a program that speaks jobs-iroh's client protocol over iroh
in front of another scheduler, and serves people by name: somebody whose
iroh key is registered with it. A person sets `JOBS_SERVER` to the gateway's
endpoint ID and runs `jobs-client remote-build` or `remote-test`. The
clients up to 0.36 could not do that, for two reasons:

1. **Keys.** `amber-store/core` 0.9.0 reversed the layout of a key. A client
   on core 0.0.7 computes another key than a peer on the new core for the
   same bytes.
2. **Who a client is.** A jobs-server serves whoever knows its endpoint ID,
   and a client made a new iroh key at every dial. A client has to keep a
   key, and show on every connection that it holds it.

0.37 is jobs-iroh on the new core, with a kept client key and an
*introduction* on every client connection, on new versions of the three
client ALPNs. The same client works at jobs-iroh's own `jobs-server`, with
every command: there is one client, and it tells a jobs-server from a
gateway by one byte. The gateway itself is not in this repository.

## 2. The kept key

- **One ed25519 key a machine's user**, in `client.key` in the client's data
  directory (`--data-dir`, `JOBS_DATA_DIR`, else `$XDG_DATA_HOME/jobs-iroh`,
  else `~/.local/share/jobs-iroh`): 64 hex characters of the seed and a
  line feed, mode 0600.
- Made at first use, by whichever command needs it first. It is written
  under a temporary name (`client.key.tmp-*`) and **hard-linked** into
  place: a link fails when the name is taken, the loser reads the winner's
  file, so commands starting at once end with one key. The file is whole
  whenever it is there.
- A file that is there but holds no key (or cannot be read) is an error and
  is **never replaced**: the key is who this client is to a gateway.
- `introduction.LoadOrCreateKey(dir)` is the one implementation, exported
  for other programs that read the same file. `jobs-client key` prints the
  key's endpoint ID — 64 lower-case hex characters and a newline, nothing
  else on stdout — making the key when there is none.

**The key binds no endpoint.** A relay keeps one session for an endpoint ID:
with go-iroh 0.3.0 and its relay, two endpoints with one key stall each
other within seconds (tried, every endpoint relay-only). A client binds an
endpoint for the API, one for the store and one for each shard, and
commands run side by side. So every endpoint keeps a **fresh** key, with
and without `--addr` — made explicitly at each bind (`amberclient`'s
`bindAndResolve`, `bindShardEndpoint` and the legacy shard bind), because
the introduction needs the endpoint's ID — and the kept key signs for each
connection.

## 3. The introduction

The first stream a client opens on **every** connection of a client ALPN
carries one frame and nothing else, 108 bytes, and the stream's end:

| Bytes | |
| --- | --- |
| 4 | `JGI1` |
| 32 | the kept key's endpoint ID |
| 8 | good until: Unix seconds, big-endian (the client signs for ten minutes) |
| 64 | ed25519 signature by the kept key |

The signature is over, in this order: the 28 bytes `jobs-gateway
introduction v1`, the server's endpoint ID (32), the connection's own
endpoint ID (32: the fresh key's, `ep.ID()`), and good-until (8). "The
server" is the endpoint the connection reached: for a shard on a data
endpoint that is the data endpoint's ID. An introduction therefore cannot
be replayed on another connection or at another server.

The server reads it, checks the signature against the endpoint ID QUIC
proved for the connection and against its own ID, checks the end, and
answers **one byte** on that stream, then ends it:

- `0x01`: a jobs-server. It serves everything a jobs-server does.
- `0x02`: a gateway. It serves a client's requests only (§7).

The client takes either as welcome, keeps which it got, and treats any
other byte (or more than one) as an error. A connection the server does not
take is closed instead, with an application close code and a reason in
words:

| Code | Meaning | Sent by |
| --- | --- | --- |
| 1 | the key is not registered | gateway |
| 2 | the key's owner may not use this | gateway |
| 3 | the gateway could not find out whose key it is; try again later | gateway |
| 4 | no introduction, or a wrong one (the reason says what; for a clock that is off it gives both times) | either |

Package `introduction/` holds all of it: `Make` and `Verify` (the frame),
`Send` (the client's side: opens the first stream, returns the `Kind`),
`Read` → `Incoming.Welcome` / `Incoming.Refuse` and `Accept` (the server's
side), the kinds, the close codes, `Refusal` / `AsRefusal`, and the key
file.

## 4. The server's side

`serve.introduced` wraps the handler of each client ALPN — at the main
endpoint for `jobs-build/2.0`, `jobs-admin/2.0` and `jobs-amber-admin/2.0`,
and at each data endpoint for `jobs-amber-admin/2.0`, there for that
endpoint's own ID. The wrapped handler's accept loop starts only after the
introduction was answered, so **no request is served on a connection before
its introduction is accepted**.

- Reading is bounded: 108 bytes and the end of the stream (the server asks
  for one byte more than a frame, so a longer one shows), within 10 seconds
  (`introduction.ReadTimeout`). A connection that sends nothing in that
  time, a short or long frame, a frame whose stream is not ended, or
  anything else is closed with code 4 and the reason.
- A good-until more than a day ahead (`MaxAhead`) or more than two minutes
  past (`MaxPast`) is refused; the reason gives the introduction's time and
  the server's.
- It keeps serving whoever comes: it verifies the introduction and keeps no
  list of keys. No configuration is needed and no key has to be registered.
  The connect log names the kept key (`client=`) beside the connection's
  endpoint ID (`remote=`).
- A client races its candidate addresses and introduces only the winner; the
  connections it drops are closed with no introduction. That is no refusal
  (`introduction.ErrNoIntroduction`) and is logged at debug; so is a
  connection cut by a shutdown.
- The introduction's stream is fully ended on both sides — the client ends
  its send side after the frame and reads the server's end after the byte —
  so that it gives its stream credit back.
- The runner ALPNs are served as before, without an introduction.

## 5. The client's side

- `amberclient.Options.Key`. `Dial` introduces the control connection;
  `Client.Gateway()` says the kind. A zero key sends no introduction: that
  is the runner's ALPNs (and a stock amber-serve).
- `amberclient.DialConn` introduces when given a key; `DialConnKind` also
  returns the kind (the framed API of `clientcli`, `tui` and the registry's
  admin dial).
- **Every shard connection is introduced** before it is handed to the pool,
  on each of the three paths of `dialShard` (the record-authenticated data
  endpoint, the dedicated port under the server identity, the control
  candidates — the last is also the whole path at a gateway). The round
  trip is part of the dial, under the dial's context: a shard that does not
  get through it in time is closed, never pooled, never attached.
- A client waits for the answer under its context; with none it waits 30
  seconds (a gateway may have to ask somebody whose key this is).
- **A refusal is final.** `introduction.AsRefusal` finds it anywhere in an
  error chain (a connection closed by the peer with code 1–4); `jobs-client`
  prints `jobs-client: the server refused this client: <reason>`, the reason
  verbatim, and nothing tries again: `retrySingle` does not retry one, the
  TUI's two-second poll and the build view's watch and log retries treat it
  as they treat an answered error (`tui.isFinal`), and the TUI's client
  makes no further dial once refused.
- `clientcli/`: every remote command loads the key from the data directory
  once and passes it to its dials. `watch`, `logs`, `status`, `diagnose`,
  `delete`, `retry`, `admin` and `tui` gain `--data-dir` (`JOBS_DATA_DIR`)
  for it; they open no store and take no store lock.
- `tui/`: the key on every dial and redial; `tui.Run` asks the server before
  it takes the screen.
- `registryd/`: the registry keeps a key of its own in its data directory
  and introduces with it on both dials (the store, and the admin dial of the
  tag list).
- `runnerd/`: no introduction.

## 6. The ALPNs

| 0.36 | 0.37 | |
| --- | --- | --- |
| `jobs-build/1.0` | `jobs-build/2.0` | introduced |
| `jobs-admin/1.0` | `jobs-admin/2.0` | introduced |
| `jobs-amber-admin/1.0` | `jobs-amber-admin/2.0` | introduced |
| `jobs-runner-nats/4.0` | `jobs-runner-nats/5.0` | no introduction |
| `jobs-runner-amber/1.0` | `jobs-runner-amber/2.0` | no introduction |

The client version says which family of keys a peer is on and that it
introduces itself: mixed releases fail in the handshake instead of reading
each other's keys wrongly. The runner's are raised for the reason every
earlier bump of `jobs-runner-nats` had: an old runner would compute other
keys for the same trees, and runners take work off queues where no
handshake stops them.

A 0.37 client at a 0.36 server says: `… the server does not speak
jobs-admin/2.0: it is of another release of jobs-iroh than this client
(0.36 and before speak the 1.0 protocols), or no jobs server: …` before the
raw TLS line (`amberclient.connectError`). A 0.36 client at a 0.37 server
gets the raw `tls: no application protocol`.

The frames of the API and of the store protocol did not change with the
versions.

## 7. What a client does at a gateway

By the welcome byte `0x02`:

| Command | At a gateway |
| --- | --- |
| `remote-build`, `remote-test`, `watch`, `logs` | work |
| `status`, `diagnose`, `delete`, `retry`, `admin stats\|fleet\|requests\|refs\|gc\|pin\|unpin`, `tui` | say so themselves and send nothing but their introduction: `jobs-client: <command> is not served by a gateway` (exit 1). `tui` asks before it takes the screen |
| the `jobs-client diagnose …` hint after a failed `remote-build`, `remote-test`, `watch` | not printed |
| `jobs-registry` | not served: it needs the admin refs API and pins. At start it dials the store once, for at most 10 seconds: at a gateway, or at a server that refuses its key, it exits with `jobs-registry is not served by a gateway` or `the server refused this registry: <reason>`. No answer: it starts as before and serves what it has offline. When a later dial meets a gateway or a refusal, that request is answered 503 with the sentence, which is logged, and nothing is sent on the connection |

A gateway serves `submit`, `watch`, `logs` and `cancel`, on `jobs-build/2.0`
and `jobs-admin/2.0` alike; on `jobs-amber-admin/2.0` it serves `TPush` to
`client-push/<id>`, `TPull` and `TAttach`, names no data ports and no data
endpoints, and takes the extra connections of a sharded transfer on its one
endpoint, each introduced. Any other frame is answered by an `error` frame,
which the client prints as it is. Replies may carry fields this client does
not know and leave out optional ones. A server may send a snapshot only
when something changed, so the classic block view counts a running node's
`ElapsedMs` on by the client's own clock from when the snapshot arrived.

Both sides have to give the same source the same K and F. That is why 0.37
also keys a source tree by what it holds (uid and gid 0, mtime
`CoverEpochNano`, mode kept — `amber.IngestSourceDir`): a peer that
normalises computes other keys than a client that does not.

## 8. Testing

- `introduction`: made and verified; refused for another connection,
  another server, another key, an end that passed or is too far ahead, a
  short, long or absent frame — as pure frames and over a real loopback
  connection. **A fixed vector of the 108 bytes** (`TestVector`: kept key
  seed 32 × `0x01`, server 32 × `0x02`, connection 32 × `0x03`, good until
  2026-12-02T12:00:00Z) pins the wire contract, and re-derives the signed
  message by hand with `crypto/ed25519`.
- The key file: made once by twenty at once; mode 0600; a broken file is an
  error and is not replaced.
- `introduction/introtest.StartGateway` is a stand-in gateway on loopback
  for the client side: it reads and verifies every introduction, answers
  `0x02` (or closes with a refusal code; `Hold` makes it say nothing), and —
  given a jobs-server to stand in front of — forwards each stream to it over
  an introduced connection of its own. `remote-build`, `remote-test`,
  `watch` and `logs` run through it end to end; the commands a gateway does
  not serve are checked to send no stream.
- At a real jobs-server on loopback: every client command; a sharded push
  and pull whose shards the server's connect log shows at the data
  endpoints under the kept key; a connection without an introduction, or
  with one for another endpoint, closed with code 4 on each client ALPN and
  at a data endpoint; the 1.0 ALPNs failing in the handshake; a TUI client
  that redials introduced; the registry's pull and tag list under its own
  key; the runner on its ALPNs with no key.

## 9. Not covered here

Relays, discovery and hole punching on go-iroh 0.5.1 are not exercised by
the suite (loopback, direct addresses only), nor is anything that needs
user namespaces: the self-build and real sandboxed builds. They are tried
on real machines in a ticket of their own, with the release of 0.37.0. The
relay stall of §2 was tried on go-iroh 0.3.0 only; it changes nothing in
what is built here.
