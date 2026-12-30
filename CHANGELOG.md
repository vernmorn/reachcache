# Changelog

## v0.2.0 - 2026-12-30

Complete rewrite of ReachCache with no v0.1.x API compatibility layer.

### Breaking changes

- New public API built around explicit `Group` / `Node` ownership; global
  `groups` registry, package-level mutable defaults and `panic`-based
  constructors are removed. Constructors validate configuration and return
  errors wrapping `ErrInvalidConfig`.
- Distributed model replaced by **owner-only caching with one-hop forwarding**.
  Non-owner nodes no longer keep replicas, synchronize writes asynchronously or
  rely on `from_peer` context markers.
- `Store` interface updated to a single `Set(key, value, ttl)` contract with
  byte-budget semantics for both built-in policies.
- `ByteView` no longer exposes internal bytes (`Bytes` removed); `NewByteView`
  copies its input and `ByteSlice`/`String` return copies.
- `Stats` is now a typed struct instead of `map[string]interface{}`.
- Built-in unauthenticated HTTP stats server removed; callers expose
  `Group.Stats()` with their own access control.
- gRPC protocol rewritten as `reachcache.v1` under `internal/proto`; errors use
  standard gRPC status codes plus machine-readable reason prefixes.

### Added

- `store` package: shared sharded engine with FNV-1a sharding, global byte
  budget convergence, TTL (lazy + background sweep), async serial reentrant
  eviction callbacks, `LRU` and rewritten `LRU-2` (SLRU with probation/
  protected queues), typed `Stats`, pluggable via `GroupConfig.NewStore`.
- `internal/flight`: singleflight with atomic registration, per-caller context
  cancellation, leader-cancellation isolation, panic-to-error recovery and
  instance-checked cleanup.
- `internal/ring`: deterministic consistent-hash ring (fixed 100 virtual
  nodes, CRC32, v1 algorithm) as immutable snapshots.
- `Group`: lazy source loading through `Getter`, load guard (per-key version +
  Clear epoch) preventing stale loads from overwriting concurrent writes/
  deletes/clears, `SetWithTTL`, typed `Stats`, idempotent `Close` with in-flight
  load tracking, Getter error wrapping/panic recovery.
- `Node` with `NewNode` / `NewGroup` / `Start` / `Close`, deterministic ring
  snapshots with self always included, owner-only routing, graceful shutdown
  with forced stop on ctx timeout, discovery supervision with retry/backoff and
  start rollback on failure.
- `internal/transport`: gRPC server (health service, TLS ≥ 1.2, bearer token
  interceptor with constant-time comparison, message size limits) and lazy
  per-address client pool (TLS verification, token credentials, clean close).
- Public `PeerError` with `errors.Is` sentinel mapping for remote failures
  (group not found/closed, key not found, value too large, unavailable,
  deadline/canceled, unauthenticated, internal).
- Service discovery: public `Resolver` / `Registrar` interfaces,
  `StaticResolver` (latest-wins snapshots), `EtcdResolver` (TLS/credentials,
  `/reachcache/v1/services/{service}/members/{addr}` key space with trailing
  slash, leases + keepalive re-registration, initial Get + revision+1 watch,
  compaction/channel-close resync with backoff, idempotent Close).
- Optional real-etcd integration test gated by `REACHCACHE_ETCD_TEST=1`.
- Examples: `examples/single` and two-node `examples/cluster`.
- CI workflow (gofmt, vet, build, race tests, examples), `docs/DESIGN.md`,
  `docs/BENCHMARKS.md`, rewritten `README.md`.

### Changed

- Go module `go 1.26`; removed `github.com/sirupsen/logrus` in favor of
  optional `*slog.Logger`.
- Eviction callbacks are async, serial FIFO per store, executed outside all
  locks and reentrant-safe; `Close` drains the callback queue.
- LRU eviction no longer stale-deletes concurrent writes; LRU-2 updates
  always return the latest value with single entry accounting.
- Security defaults are fail-closed: nodes require TLS and `AuthToken` unless
  `AllowInsecure` is explicitly set; etcd requires TLS unless `AllowInsecure`.

### Removed

- Legacy root package implementation (`cache.go`, `group.go`, `peers.go`,
  `server.go`, `client.go`, `cache_test.go`, etc.), old `consistenthash`,
  `singleflight`, `registry`, `proto` packages and old examples.
- Tracked build artifacts (`examples/single/single.exe`, `examples/single/users.db`).
- Unsupported v0.1.x APIs (`NewServer`, `NewClientPicker`, `WithPeers`,
  `WithCacheOptions`, HTTP stats endpoint, etc.).

## v0.1.2 - 2026-12-30

- Removed tracked build artifacts and database file; added `.gitignore` rules
  for `*.db` / `*.db-*`.
- Added v2 design document (`docs/DESIGN.md`).

## v0.1.1 and earlier

See git tags and commit history (`v0.1.1`, `v0.1.0`, `v0.0.3`, `v0.0.2`,
`v0.0.1`).
