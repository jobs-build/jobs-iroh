# CLAUDE.md

## What this is

jobs-iroh is a way simpler, **non-distributed** port of jobs: one server, N
runners, a client, connected only by iroh QUIC — no k8s, HTTP, WebSockets,
CRDTs, gossip, or signing keys. It embeds NATS (JetStream, `DontListen`) for
scheduling and amber-store-core as the content-addressed store. Three core
binaries (`jobs-server`, `jobs-runner`, `jobs-client`) and five ALPNs on one
server endpoint: `jobs-build/2.0`, `jobs-runner-nats/5.0`,
`jobs-runner-amber/2.0`, `jobs-admin/2.0`, `jobs-amber-admin/2.0` (0.37
raised all five: stores on amber-store/core 0.12.0 are of another key
family, and a client introduces itself on every connection of the three
client ALPNs — `introduction/`). The build
model (Starlark recipes, canonical-CBOR identity, hermetic sandbox,
self-bootstrapping fetchers/shell) is ported from jobs intact. A fourth,
optional binary — `jobs-registry` — is a read-only OCI registry serving build
outputs as pullable images (HTTP is its outward face only; it talks to the
server exclusively over iroh).

## Docs

- `docs/architecture/architecture.md` — **design source of truth**, written
  ground-up for this system. Keep code consistent with it; flag
  disagreements early.
- `docs/design/*.md` — dated design/implementation specs (historical
  record).
- `docs/research/*.md` — subsystem maps of the SOURCE systems the port draws
  from (jobs, amber-store-core, amber-store-iroh, nats-iroh). File:line
  citations point into those upstream trees, not this repo.

## Build & test

Go toolchain comes from the Nix devShell. The default shell also carries the
four commands, built from the checkout by gonixgo: it needs `--option
allow-unsafe-native-code-during-evaluation true` (`.envrc` passes it) and
cannot be entered while the code does not compile. `.#bare` is the toolchain
alone and has neither limit — use it for one-off commands. A new package
directory goes into `.envrc`'s watch list; Nix sees only git-tracked files:

```sh
direnv allow                       # or:
nix develop .#bare -c go test ./...
nix develop .#bare -c go build ./...
```

`GOPRIVATE=github.com/jobs-build/*` is required for module fetches
(set in `.envrc`). `nix develop .#bare -c gofmt -l .` must print nothing —
treat any output as a failure.

**Cross-compile for macOS after touching any `_linux.go`/`_other.go` pair.**
Build tags mean `go build` on Linux never type-checks the `!linux` twin —
a field added to one side and not the other compiles here
and breaks every macOS developer (this is exactly how `SandboxedPluginCaller
.Dir` shipped broken from v0.11.0 through v0.14.0):

```sh
nix develop .#bare -c env CGO_ENABLED=0 GOOS=darwin GOARCH=arm64 go vet ./...
```

`vet` rather than `build` — it type-checks `_test.go` files too. Windows is
not a target (amber-store-core is unix-only).

The repo-root `TESTS.jobs` runs the suite, `gofmt -l .` and that darwin vet
hermetically: `jobs-client test` (Linux with user namespaces), or `mb test .`
in a monoban session (`assimilate-tests.yaml` names the platforms for it).
It covers the whole repository, leaves out only `fetchers/hostshell` (a real
`nix build`), and FAILS without nested user namespaces, where a plain
`go test` would skip the sandbox-driving tests. Run it before landing:
GitHub's checks run no Go test.

The repo-root `BUILD.jobs` is the JOBS self-build (all four binaries,
offline `go build` via plugin-go + gomod imports). Verify it end-to-end with
`nix develop .#bare -c go run ./cmd/jobs-client build`; a rerun must be `(cached)`.
Its pins (plugin-go rev+sha256, Go toolchain version+sha256 — must satisfy
go.mod's `go` directive, `GOTOOLCHAIN=local` never auto-downloads) are
documented in the recipe header and bumped together, in `TESTS.jobs` too.

## Release process

Every release is: bump `version/version.go` (the ONLY change in the release
commit), tag, push, GitHub release. **Pushing the tag starts the
[Release images](.github/workflows/release-images.yml) workflow**, which
publishes the three images to GHCR (`ghcr.io/jobs-build/jobs-iroh-server`,
`ghcr.io/jobs-build/jobs-iroh-runner`, `ghcr.io/jobs-build/jobs-registry`).
The images are part of the release, not an optional extra — a tag without
them leaves the `:latest` tags pointing at older code than the tag suggests,
and a Kubernetes rollout of the tag has nothing to pull — so watch the run to
the end. Patch releases included.

```sh
V=0.14.1                                    # version/version.go already bumped
git add version/version.go CHANGELOG.md
git commit -m "Release v$V: <headline>" && git tag "v$V"
git push origin main && git push origin "v$V"
nix develop .#bare -c gh release create "v$V" --verify-tag --repo jobs-build/jobs-iroh \
  --title "v$V — <headline>" --notes "…"

# The tag push started the image workflow; wait for it.
gh run list --repo jobs-build/jobs-iroh --workflow release-images.yml --limit 1
gh run watch --repo jobs-build/jobs-iroh --exit-status <run id>
```

The workflow runs one job per image. From a checkout of the tag it refuses a
tag that doesn't match `version/version.go`, cross-compiles the binary for
linux/amd64 + linux/arm64 (CGO off, `-trimpath`) into `deploy/<binary>/` and
fails unless it is stamped `vcs.modified=false`, builds the COPY-only
Dockerfile with `docker buildx` for both platforms (no QEMU, no
provenance/SBOM attestations, so no `unknown/unknown` rows), pushes `v$V` —
and `latest` only when the tag is the highest `v*` tag — and checks the pushed
index holds exactly linux/amd64 and linux/arm64. To publish or republish an
existing tag, run it by hand: `gh workflow run release-images.yml --repo
jobs-build/jobs-iroh -f tag=v$V`. Pull requests touching the workflow or a
Dockerfile build the images without pushing. Server and registry run as
distroless `nonroot` (65532; give them their `/data`), the runner as root
(its sandboxes need it). Releases up to v0.35.0 went to Docker Hub as
`dmilhdef/jobs-iroh-server`, `dmilhdef/jobs-iroh-runner` and
`dmilhdef/jobs-registry`; those tags stay, nothing new is pushed there. Keep
`CHANGELOG.md` in step: it is the in-tree record, the GitHub release notes are
the outward one.

## Package map

| Package | What it is |
|---|---|
| `amber/` | Store seam over amber-store-core (v0.12.0 keys; SQLite refstore `refs/refs.sqlite`; zstd packstore — changes no key). Pinned chunk params (core's ByteOpts defaults by name: 32Ki/512Ki/1Mi; ItemBits 7) are **identity-critical** — never change them; `BuildFile` keys data ≤ 32Ki as its one blob without a chunker (same key, speed only). `Open` takes the store's OWN lock — exclusive non-blocking flock on `<dir>/lock`, error wraps `unix.EWOULDBLOCK` (core's packstore lock is shared now; one collector a store relies on this) — and refuses a 0.36 store BEFORE writing anything (`ErrOldStore`; sign = `refs/MANIFEST-*` or `refs/pebble-migrated/`; `IsOldStore`, `OldDataError` builds each binary's one line). **A source tree is keyed by what it holds**: `IngestSourceDir`/`BuildSourceDir` store every entry with uid/gid 0 + mtime `CoverEpochNano`, mode kept (two checkouts of one commit = one K/F; a gateway must compute the same); a fetcher's output keeps its metadata — `IngestFetchedDir(Stats)`/`BuildFetchedDir`, what `runner/importjob.go` calls. Sibling-sources ops: PruneTree/NormalizeTree (covered trees, uid/gid=0 + ZIP-epoch mtimes — KP is mtime-immune), OverlayTree (generated sources), BuildKPTree ({job.cbor, platform, v, src/}). Source and fetched ingest exclude `.git` at every level. SetObserver/SetRefGuard GC seams (nil-safe: unset = current behavior). |
| `introduction/` | The client's kept key and the introduction of every client-ALPN connection: `Make`/`Verify` (the 108-byte frame — **wire contract shared with gateways**), `Send` (client: first stream, returns the `Kind` — `Server` 0x01 / `Gateway` 0x02), `Read`→`Incoming.Welcome`/`Refuse` and `Accept` (server: 108 bytes + stream end within `ReadTimeout` 10s, good-until within −2m/+24h), close codes 1–4, `Refusal`/`AsRefusal` (finds a refusal anywhere in an error chain), `ErrNoIntroduction` (race losers — no refusal), `LoadOrCreateKey(dir)` (`client.key`: 64 hex + LF, 0600, temp file hard-linked into place; a broken file is an error, never replaced). |
| `introduction/introtest` | TEST SUPPORT only: `StartGateway` — a stand-in gateway on loopback (answers 0x02 and forwards streams to a real jobs-server, or refuses with a code; `Hold`/`Release`/`Refuse`, `Clients`/`Conns`/`Streams` counters) — and `NewLog` (slog capture). |
| `cover/` | **Identity-critical shared** closure walker + KP derivation (sibling-sources design): pin expands declared+discovered paths (component-wise in-store symlink chase, ELOOP budget 40, dangling warn-keep, escaping fail + `sources_allow_escaping`) into `Pinned.Sources`; `WalkClosure` expands complete covers (no dir seed, workdir validation) into `Pinned.Closure`; `cover.Derive` (used identically by pin runner, server pin-commit, local pipeline) = prune + generated overlay + KP tree. `cover.ResolveInputs` + `cover.DeriveTest` (tests design) = the test-run key KT: the KP tree's `src/` + a `TestJob` with inputs resolved to content keys (used identically by the server's testvalue advance and the local pipeline). Bump `amber.KPVersion` on ANY semantic change here or in PruneTree. |
| `natsiroh/` | NATS-over-iroh tunnel (dialer + stream proxy). The dialer writes a `0x00` stream preamble because the NATS server speaks first. |
| `wire/` | Frozen scheduler wire contracts: node names, phases, Job/Result CBOR, size-class ladder, NATS subject/stream layout. |
| `api/` | Frozen client API frames (4-byte BE length + CBOR `{t,b}` envelope) for the build/admin ALPNs (`jobs-build/2.0`, `jobs-admin/2.0` — the frames themselves did not change with the ALPN). Replies: `MaxFrame` 128 MiB, `ReadFrame`/`DecodeBody` with array/map limits tied to it (never the CBOR library's 131,072 default — issue #22); requests — what the server reads from open peers — `ReadRequest`/`DecodeRequest`, 16 MiB and default limits (decode amplification). `refs` is **always one page** (`After` cursor, `More`, `Matched`; Limit clamped to `MaxRefsPage`, 0 included) — no reply may carry the whole ref list. |
| `events/` | Build-event schema + OutputWriter (32KiB chunks, 64KiB/100ms flush) — events ride core NATS via the Sink seam. |
| `sched/` | Server scheduler: in-memory node graph (join = get-or-create, doneness = ref existence), unfold, ref gate, JOBS/RESULTS/status-KV folds, retry classes, per-kind PullRefs, log fold rings, durable FAILURES records + Diagnose. Nodes carry display-only labels (recipe dep names/dirs/fetchers, root from SubmitRequest.Label) — never identity. Forwards `wire.Result.ReadRefs` to the tracker before commit logic. `testvalue` orchestrates tests: shared buildfrom/pluginresolve/pin, inputs required under the testvalue itself, `deriveKT` once they are done, `testrun(KT)`, `test-passed:F` alias. Jobs carry `PullKeys` (the server's key per `PullRefs` entry). A submit re-activates failed nodes in the closure it joins (`retry.go`; `Retry` does it for an existing request) — FAILED is sticky only until someone asks again. |
| `reftrack/` | Server-side ref access tracker: touch/pin/expire + CBOR snapshot (`<data-dir>/refaccess.cbor`, decoded with `MaxEntries` map pairs); protected classes shell:/fetcher:/seed-src:; build-output(-deps) family shares one clock. A present-but-unreadable snapshot is an ERROR, never "no state" — it holds the pins. |
| `gcsweep/` | Host-agnostic GC engine (extracted from serve): reftrack + collector + sweep pipeline + trees/fetcher-dir sweep; embedded by server, runner (hourly loop) and client (stamp-gated per-command sweep + `gc` command). An unreadable snapshot **halts** it (`ErrHalted` from Sweep/Pin, no flush ever rewrites the file, `Stats.Halted`) until a sweep re-reads it successfully (restored, or moved aside = first start); a missing one is a first start. Snapshot writes fsync file + dir. Reconcile reads names only (`RefNames`). |
| `serve/` | jobs-server composition: iroh Router × 5 ALPNs, embedded NATS + embedded store, build/admin API handlers, bootstrap seeding, GC runner (thin `gcsweep` adapter to `api.GCStats`). The three client ALPNs go through `introduced(…, self, h)` — nothing is served before the connection's introduction is verified and answered 0x01; data endpoints wrap `jobs-amber-admin/2.0` with their OWN ID; the server keeps no key list (serves whoever comes), the connect log names the kept key (`client=`). Runner ALPNs use plain `logConns`. `format.go`: `<data-dir>/format` marker (`2`), written at first start; no marker + any of `store/`, `nats/`, `refaccess.cbor` = data of 0.36, refused with `amber.OldDataError` (server.key alone is a first start). `Server.DataEndpoints` exposes the data endpoints. |
| `runnerd/` | jobs-runner daemon: boot self-test build gate, lane consumers per fitting size class, admission accounting, pull-inputs → drive stage → push-outputs → result-before-ack (MsgId dedup). A local ref short-circuits a pull only when it names the job's `PullKeys` entry — the runner's store holds its OWN bindings (every driver writes locally, losing attempts and pre-wipe caches included), so a name alone proves nothing. Dials `jobs-runner-nats/5.0` + `jobs-runner-amber/2.0` with NO key (no introduction); refuses a 0.36 data dir (`store/`, `cache/`, `refaccess.cbor`). |
| `amberiroh` (external) | Store sync over iroh QUIC, imported from **`github.com/amber-store/transport-iroh/amberiroh`** — the facade over transport-iroh's `protocol`, `wantsync`, `server` and `relaymode`. This repo carried a vendored copy from 2026-07-27 to 2026-09-07; it is gone and must not come back: protocol or server changes land upstream first, then the pin here is bumped. Wire protocol (length-prefixed CBOR frames, amberpack payloads chunked into `TData`), the have/want transfer loop, and the `Server` that `serve/` mounts on `jobs-runner-amber/2.0` + `jobs-amber-admin/2.0` through `HandleStream` — the router owns dispatch. `ALPN` (`amber-store-iroh/1`) is a **wire constant**: renaming it breaks every peer. `TRefList` answers every ref in ONE frame (16 MiB, 131,072 elements — unreadable on a busy server; issue #22): never list every ref to find one — `amberclient.GetRef` is a pull that wants nothing (TPull → TRef → empty TWants), and browsing goes through jobs-iroh's paged admin `refs` API. TAccept/TRef advertise per-endpoint `DataEndpoints` records (identity + candidates); their presence signals the 10s attach gather window. TPin pin-asserts + OnAccess/OnPin/RefGuard hooks for the GC tracker/collector. |
| `amberclient/` | Importable amber sync client over `amberiroh`: dial by endpoint ID, Push/Pull (+WithProgress), `GetRef` (point lookup as a pull that wants nothing — any server, a read for its GC clock), `Refs` (the one-frame TRefList; small stores and tests only). Transfers are sharded (`Conns`, default 4): extra QUIC connections attach to the server's transfer token, want rounds deal across all channels; degrades to the single control stream. Shard dials authenticate the advertised data-endpoint identity and, on discovery dials, bind the relay/net-report stack to hole-punch; extras are skipped (not demoted) while the control path is relayed. Shard conns are pooled (punch once, reuse; grow to PoolMax=12 under concurrency — growth dials in the background, never on a transfer's critical path; shrink after idle). Transfers are reserve-first once the server's data endpoints are cached: DataConns promises only reserved **direct-path** entries; relayed entries are parked (held for the punch, never dealt to, abandoned after ~5 min), so small transfers ride the direct control stream instead of relay shards. `Options.Key` (the kept key; zero = no introduction = the runner's ALPNs): `Dial` introduces the control connection, `dialShard` EVERY shard on each of its three paths (for the endpoint it reached — a data endpoint's own ID; part of the dial, so a shard that misses the budget is closed, never pooled), `DialConn`/`DialConnKind` the raw API connections; `Client.Gateway()` says what answered. Every endpoint binds a FRESH key, made explicitly. `retrySingle` never retries a refusal; `connectError` words the ALPN mismatch of another release before the raw TLS line. |
| `runner/` | Ported stage drivers + sandbox executors; local build/run pipeline (`driveFStages`), develop PTY shell, OCI image export (single-layer docker-load tar + two-layer `AssembleOCIImage` for the registry). `RunTest` (the buildrun assembly over `build-pinned:<KT>`, no output, bounded by the pinned `timeout` — default 5m — and `test-passed:<KT>` on exit 0) + the local test pipeline (`TestFromSource` → `driveTestStages`); `loadBuildFromEnv` reads a test F-tree's top-level `TESTS.jobs` and sets `Test`, which `RunPin` turns into `recipe.EvalTest`. |
| `registryd/` | jobs-registry daemon: read-only OCI Distribution API (images named `jobs:<K>` — one repo, tags are build keys), on-demand K→F resolve (two `GetRef` point lookups; tags walk the server's paged admin `refs` API on `jobs-admin/2.0` — `adminrefs.go`) + amberclient sync into a private store, two-layer image assembly (shell baked by default like `run`/`image`), uncompressed layers streamed from the CAS per request (never cached; the record's layer recipes are the index), manifest/config blob cache with last-read TTL sweep, offline reassembly from records. Pins served images on the server (TPin, hourly re-assert). Keeps a key of its own (`<data-dir>/client.key`) and introduces both dials; at start one store dial bounded at 10s (`startProbe`): a gateway (`errGateway`) or a refusal ends `Run` with the sentence, no answer starts as ever; later a gateway/refusal is a 503 with that sentence (`unwelcome`, `mapError`), nothing sent. Refuses a 0.36 data dir (`store/`, `repos/`, `blobs/`). |
| `clientcli/` | jobs-client command surface: local + remote commands, store flock, liveView TTY progress (NO_COLOR-aware). `introduce.go`: every remote command loads the kept key once (`clientKey`/`loadClientKey`) and passes it to its dials (`dialCmd`; `dialServerOnly` for what a gateway does not serve → `notServedError`, nothing sent but the introduction); `ErrorLine` is what main prints (`jobs-client: the server refused this client: <reason>`, `jobs-client: <command> is not served by a gateway`, else `error: …`); `diagnoseHint` is silent at a gateway. The classic watch block counts a running node's `ElapsedMs` on by the client's clock since the snapshot arrived (`snapshotBlock(snap, elapsed, age)`). `contextroot.go` owns source resolution — `repoRoot` (pure `.git` walk, the ONLY repo detection; no `git` subprocess), `defaultSource` (cwd walk-up for an omitted `--source`), `resolveContextRoot` (re-anchor to the context root). Local and remote MUST both go through `resolveSource` in that order or the local↔remote F join breaks. |
| `tui/` | bubbletea admin TUI over `jobs-admin/2.0` (builds watch/logs/cancel/delete, fleet, stats + warnings, refs paged with `n`/`p`) + the standalone build view (`RunBuildWatch` over the `BuildStreams` seam; `buildtree.go` folds `NodeSnap.Deps` into logical rows) that remote-build/watch run on a TTY. Never block in Update — network I/O only inside tea.Cmd goroutines. Every dial and redial is introduced with `Config.Key`; a refusal or a gateway (`ErrGateway`) is final — asked before the screen is taken, never retried, `Run` returns it; `isFinal` gates the two-second poll and the watch/log retries. |
| `builddef/`, `recipe/` | Build definition identity (canonical CBOR) + Starlark recipe evaluation — ports, seam-swapped. |
| `bootstrap/` | Embedded seed artifacts (shell + fetchers per platform), idempotent seeding. |
| `fetchers/` | ONLY the embedded-seed sources: `github`, `hostmusl`, `hostshell`, `tarballhttps` (+ shared `tarextract`). Every other fetcher/plugin lives in its own `jobs-build/fetcher-*`/`plugin-*` repo, pinned by recipes — the in-repo copies were removed (issue #7); goplugin (incl. `go_closure`, source-closure design §8) is authoritative in `plugin-go`. |
| `sandbox/`, `tailbuf/`, `resources/`, `importdef/` | Verbatim ports from jobs — keep drift-free against upstream. |
| `cmd/jobs-server`, `cmd/jobs-runner`, `cmd/jobs-client`, `cmd/jobs-registry` | The mains (each calls `sandbox.Init()` first). |

## Binaries & commands

- `jobs-server --data-dir <dir> [--bind host:port] [--relay url]
  [--advertise-addr ip[:port]]… [--no-announce] [--data-endpoints N]
  [--gc-retention 720h] [--gc-interval 1h] [--gc-rate N] [--gc-min-free N]
  [--log-level …]` — one iroh endpoint, five ALPNs, embedded NATS + amber
  store; `--data-endpoints` (default 3) binds extra UDP sockets with their own
  punchable identities for sharded store transfers. Prints its endpoint ID on
  startup and announces it for discovery: direct interface addresses
  (auto-detected unless --advertise-addr) over mDNS on the LAN and via pkarr
  over the internet, nearest relay as fallback (relay connect is best-effort —
  an offline host still starts). GC runs hourly: refs unread for the
  retention are deleted and the store mark-sweeps; registry-served images
  are pinned forever; 0 disables.
- `jobs-runner --server <endpoint-id> [--addr host:port]… [--size c1-m2]
  [--cpu N] [--memory NGi] [--slots N] [--name …] [--data-dir …]
  [--skip-self-test] [--sync-conns N]
  [--gc-retention 720h] [--gc-interval 1h] [--gc-rate N] [--gc-min-free N]`
  — runs a boot self-test build
  (embedded shell, real sandbox) and refuses to start if it fails, then dials
  the server twice (NATS tunnel + amber sync), pulls work-queue jobs for
  every fitting class. Admission capacity is the full detected machine
  (cgroup-aware: tightest limit from the process's own cgroup up to the
  root, minus 10% reserve) — the ladder classifies jobs, not runners;
  `--cpu`/`--memory` cap a dimension verbatim, `--size` caps capacity to a
  rung, `--slots` caps concurrent jobs.
  Build work trees live under `<data-dir>/work` (TMPDIR is pointed there;
  swept every boot) — never the OS temp dir, which is a RAM-backed tmpfs
  on NixOS and fills at 50% of RAM. The four `--gc-*`/`JOBS_GC_*` flags
  (same knobs as `jobs-server`) start a `gcsweep` loop over the runner's own
  private cache after the boot self-test passes, on by default
  (`--gc-retention 0` disables); everything in that cache is re-pullable,
  so a wrong expiry only costs one re-pull.
- `jobs-registry --server <endpoint-id> [--addr host:port]… [--listen :5000]
  [--data-dir …] [--cache-ttl 24h] [--default-platform os/arch]
  [--no-shell] [--sync-conns N]` — read-only OCI registry: `docker pull
  <host>:5000/jobs:<build-K>` serves a build output as a two-layer image
  (runtime closure + platform shell, artifact), synced on demand
  from the server into a private store. Layers are **uncompressed**
  (`…layer.v1.tar`) and streamed straight from the store on every request —
  never materialised on disk — so only the manifest and config are cached
  blobs (`--cache-ttl` sweeps those); images reassemble from the local store
  without the server. It keeps a key of its own (`client.key` in its data
  dir) and needs a jobs-server: at start it dials the store once (≤ 10s) and
  exits at a gateway or when its key is refused; no answer = it starts and
  serves what it has.
- `jobs-client` — every source-building command resolves `--source` from the
  **current directory** when it is omitted: the nearest ancestor of the cwd
  holding the recipe, searched no higher than the repo root (`--source-root`
  overrides the ceiling, `--no-repo-root` pins it to the cwd, an explicit
  `--dir` suppresses the search). The resolved `context: <root> (dir …, recipe
  …)` is always printed to stderr. Identity is unaffected — the same
  `(root, dir)` pair still yields the same F. Every source-building command
  and `remote-build` opportunistically sweeps the local store afterward
  (`clientStore.MaybeGC`), stamp-gated to at most once per 24h
  (`<data-dir>/gc.stamp`) so it stays silent on all but the rare triggering
  run; retention defaults to 720h via `JOBS_GC_RETENTION` (0 disables).
  Client outputs are locally authoritative, so an expired ref just costs a
  rebuild. Every REMOTE command introduces itself with the kept key
  `<data-dir>/client.key` (made at first use); `watch`, `logs`, `status`,
  `diagnose`, `delete`, `retry`, `admin`, `tui` take `--data-dir`
  (`JOBS_DATA_DIR`) for it alone — no store opened, no lock taken.
  `JOBS_SERVER` may be a gateway: `remote-build`, `remote-test`, `watch`,
  `logs` work there, the rest say `jobs-client: <command> is not served by
  a gateway`.
  - `key [--data-dir …]` — prints the kept key's endpoint ID (64 lower-case
    hex + newline, nothing else on stdout), making the key when there is
    none.
  - `build|run|develop [--source <dir>] [--dir …] [--build-file …] [--platform …]
    [--shell-ref …] [--param k=v]…` — local hermetic build / build-then-exec
    entrypoint / interactive PTY shell in the build sandbox (flock held for the
    whole session).
  - `test [--source <dir>] [--dir …] [--test-file …] [--platform …] [--param k=v]…`
    — run the directory's `TESTS.jobs` locally (context search looks for
    `TESTS.jobs`); builds every input the recipe names (the predeclared
    `build` = this directory's own build), memo-hits `test-passed:<KT>` or
    runs and records it, under the recipe's `timeout` (default 5m — a hung
    test is killed and fails). Prints `test: <F>` / `passed: <KT>`; a failing
    test is exit 1.
  - `image -o <tar> [--tag …] [--no-shell] [--source <dir>] [<build-K>]` —
    docker-loadable OCI image from a build output. The **positional key** picks
    the mode: given one, image it as-is; given none, build `--source` (the two
    are mutually exclusive).
  - `remote-build --server <id> [--source <dir>] [--cpu …] [--memory …]
    [--no-logs] [--no-tui] [--conns N]` — push source, submit, watch, pull
    output home. On an interactive terminal (stdin+stderr TTYs) the watch
    is a full-screen TUI (`tui.RunBuildWatch`): navigable build-graph tree
    (logical rows fold the buildvalue stage chain; states, durations,
    `(cached)`) + an output pane following the selected node; `q` detaches
    (exit 0), `ctrl-c` confirm-cancels (130), success auto-exits into the
    pull, failure stays for inspection (then exit 1). `--no-tui`, non-TTY,
    old servers (no `NodeSnap.Deps`) and already-terminal requests fall
    back to the classic block view, where `--no-logs` still applies.
  - `remote-test --server <id> [--source <dir>] [--test-file …] …` — the
    `remote-build` flow for a test definition; on `done` pulls `build-from:K`
    + `test-passed:F` home and writes `test-passed:<KT>` locally so a later
    local `test` memo-joins. Views name the request a test; `status` has a
    KIND column.
  - `watch --server <id> --request-id <id> [--no-logs] [--no-tui]` —
    re-attach to a build or test; same TUI/fallback matrix minus the pull.
  - `logs --server <id> --node <name> [--follow]` — one node's captured
    output (stored head/gap/tail, raw bytes on stdout); `--follow` keeps
    streaming live chunks until interrupted.
  - `diagnose --server <id> (--request <id> | --node <name>) [--attempts N]
    [--json] [--logs-dir <dir>]` — durable failure report (all failed
    attempts with origin/class/exit, runner, timing, rusage, captured
    output); survives retries and server restarts. `--json` is the
    machine/LLM-friendly shape.
  - `status --server <id>` — one-shot plain-text requests + fleet tables.
  - `delete --server <id> (--request-id <id>… | --failed)` — cancel and
    forget requests (a failed node stays failed while any request holds
    it). `retry --server <id> (--request-id <id>… | --failed)` — re-run
    failed requests in place (same ID; a resubmit retries too).
  - `admin stats|fleet|requests|refs|gc|pin|unpin --server <id>` — thin
    frame calls; `refs [--prefix …] [--limit N]` walks the server's pages
    (one connection, `After` cursor); `stats` prints `WARNING` lines (GC
    halted, ref count past what ≤ v0.36.0 peers can list); `gc [--garbage
    0.4]` forces an immediate sweep tick, `pin <ref>`/`unpin <ref>`
    set/clear the never-expire flag.
  - `gc [--data-dir …] [--garbage 0.4] [--retention …]` — forces an
    immediate sweep of the **local** store (distinct from `admin gc`,
    which sweeps the server); prints disk/refs/store/trees/cycle stats.
    `--retention` overrides `JOBS_GC_RETENTION` for this run only.
  - `tui --server <id>` — interactive admin TUI.

## Sandbox re-exec rule

Every `main()` and every sandbox-driving `TestMain` must call
`sandbox.Init()` first — the sandbox works by re-exec'ing the binary.

## Invariants

- **Identity** = canonical CBOR (fxamacker `CanonicalEncOptions` for defs,
  `CoreDetEncOptions`+`NilContainerAsEmpty` for fstree; no-params = CBOR null
  `0xf6`, never empty map) + the pinned chunker params above.
- **Doneness = ref existence.** Checked at node creation; also crash
  recovery. "Running twice is wasteful but never wrong."
- **Objects before ref**: verify object completeness (`fstree.CheckComplete`)
  before writing any ref.
- Refs are **UNSIGNED** `reference.Reference` records — no sshsign/grants;
  transport identity is the iroh endpoint key.
- **Sibling sources** (docs/design/2026-07-26-sibling-sources.md — read it
  before touching identity, sched, pin, or the sandbox): every `dir != ""`
  def carries `ctx: 2` (widened context; `Definition.Canonical()` MUST copy
  every field or the submit canonicality check strips + rejects it). Buildrun
  is **KP-keyed** (`build-output:<KP>` is doneness AND the cross-context
  memo); `build-output(-deps):F` are server-written aliases — deps STRICTLY
  before output, aliases before the buildvalue goes done. Derived refs
  (`pin-cover/<v>:F`, `kp-tree/<KP>`, `build-pinned:<KP>`, `f-tree/<F>`)
  re-derive on demand — absence after done is a crash window, never a
  failure. Old runners are fenced by the `jobs-runner-nats/5.0` ALPN — bump
  it again whenever an old runner would produce wrong results rather than
  clean errors (5.0, with `jobs-runner-amber/2.0`: the key family of
  amber-store/core 0.12.0).
- **Source closure** (docs/design/2026-07-27-source-closure.md): `closure=`
  on the `build()` return is a **COMPLETE cover** — the build dir is NOT
  auto-seeded, mutually exclusive with `sources=`, allowed for root builds
  (`dir == ""`), carried in `Pinned.Closure`, and validated at pin time to
  cover the build dir (the sandbox workdir must exist). goplugin's
  `go_closure` kwarg computes it (pure-Go transitive import walk;
  module-root packages enumerate files + embed globs). No `KPVersion` bump
  (existing derivations are byte-identical); the `/3.0` ALPN was the fence.
- **Tests** (docs/design/2026-11-07-tests.md): `Definition.Test` selects a
  test; the test F-tree ALWAYS splices the recipe as top-level `TESTS.jobs`
  (the entry IS the mode marker — never omit it to preserve a join); the
  stages buildfrom/pluginresolve/pin are shared with builds, `testrun` is
  keyed by **KT** = `{TestJob job.cbor, platform, v, src/ from the KP tree}`
  with inputs resolved to CONTENT keys (never definitions — that is the
  whole point: the `build` input's definition changes every commit, its
  output does not); resources and `timeout` are excluded from KT. A test run
  is bounded by `Pinned.TimeoutSec` (`timeout` on `test()`, default
  `runner.DefaultTestTimeout` = 5m; `build()` rejects the field): the
  sandbox is killed at the deadline, a hard failure, no ref. `test-passed:<KT>` is
  doneness AND memo, `test-passed:F` the alias (written before the testvalue
  goes done); a failed test leaves no ref. `build-pinned:<KT>` / `kt-tree/<KT>`
  are derived refs (re-derive on demand). The `/4.0` ALPN was the fence: an
  old runner's buildfrom would bind `build-from:K_test` to the BUILD's F.
- **The introduction** (docs/design/2026-12-02-client-introduction.md): the
  108-byte frame (`JGI1`, kept key's ID, good-until, signature over
  `jobs-gateway introduction v1` ‖ server ID ‖ connection's own ID ‖
  good-until), the answer byte (0x01 server, 0x02 gateway) and the close
  codes 1–4 are a **wire contract shared with gateways — do not change a
  byte**; the fixed vector in `introduction/introduction_test.go` pins it.
  The kept key SIGNS and never binds an endpoint (a relay keeps one session
  per endpoint ID — two endpoints with one key stall each other): every
  endpoint gets a fresh key. EVERY dial site on a client ALPN must
  introduce (pass `amberclient.Options.Key`) before sending anything; the
  runner ALPNs never do. A refusal is printed verbatim and never retried.
- **Data of 0.36 is refused, never converted**: `amber.Open` returns
  `ErrOldStore` before writing anything; each binary names what to remove
  (`amber.OldDataError`). The server additionally requires its `format`
  marker next to any `store/`, `nats/` or `refaccess.cbor` — bump
  `serve.dataFormat` whenever a release cannot run on its predecessor's
  data.
- **GC expiry is rebuild-safe**: deleting a cold output ref un-memoizes,
  never corrupts (doneness = ref existence); bootstrap seeds and pinned
  refs never expire; every ref PUT goes through the collector's PrepareRef
  guard (`amber.PutRef` + transport-iroh's `server.handlePush` — a new PUT path MUST take
  the guard too). A `refaccess.cbor` that exists but won't load HALTS the
  GC (no sweep, no pin, no rewrite of the file) — re-seeding from empty
  would drop every pin and clock (issue #22); recovery is the operator's
  (restore it, or move it aside — the next sweep re-reads it and resumes). GC gotchas: `GetKey`/`GetRef` fire the access observer (a
  read IS a touch) — tests asserting expiry must check presence via
  `ListRefs`, which doesn't touch. Refs seed at first sight (safe-upgrade),
  so nothing can expire on a store's first sweep — GC tests need a seeding
  sweep before aging. ONE collector per store: `gc.Open` wipes
  `<store>/closures` and installs the guard — close a Sweeper before
  constructing another (`clientcli/gc.go`'s --retention path shows the
  pattern). `gc.Status` scores only SEALED packs (segments seal at
  256 MiB), so small/young stores report live=0/garbage=0 and pack-reaping
  is unobservable at test scale. `cache/trees/` holds in-flight
  `staging-`/`bin-staging-` temp dirs — any tooling touching trees/ must
  exempt them (the sweep collects them only past 24h).
