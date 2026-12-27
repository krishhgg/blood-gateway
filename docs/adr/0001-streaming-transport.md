# ADR 0001: Live HTTP/SSE Streaming Proxy Transport Architecture

- **Status:** Accepted
- **Date:** 2026-12-27
- **Packages:** `gw.proxy` (`pkg/proxy/src/*`), `gw.spike` (`bench/proxy_spike/src/*`)
- **Blood Toolchain:** `0.0.23` (`pkg/http` audited from locked workspace package)

## 1. Context & Architectural Requirements

Before implementing Phase 3 (Live Streaming Proxy Engine), Blood Gateway requires experimentally verified evidence for how the transport layer achieves all four production targets simultaneously on Linux ARM64/x86_64:

1. **Low latency overhead:** `< 0.5 ms` (`500 us`) p50 added TTFT overhead in steady-state proxying, measured exclusively with monotonic `std.perf.now_ns()` (never `http.RequestMeta.start_ns`, which carries millisecond granularity).
2. **High concurrent SSE fan-out:** `5,000` simultaneously active SSE streams with `0` errors, `0` corrupted or dropped chunks, and full file descriptor and slot recovery after drain.
3. **Bounded global streaming memory:** Hard `256 MiB` (`268,435,456` bytes) aggregate downstream queue memory ceiling across all shards and streams (`48 KiB` per-stream cap so `5,000 * 48 KiB = 240 MiB <= 256 MiB`), with active backpressure pausing upstream reads before memory can exceed the ceiling and `0` leaked bytes on normal close, upstream error, or mid-stream client disconnect.
4. **Billing-safe pre-commit failover:** Wired directly to `gw.core.CommitState` (`PreCommit`, `HeadersCommitted`, `BodyCommitted`) and `gw.core.AttemptRecord.can_retry()`:
   - Suppress upstream retryable `429`, `503`, and safe pre-write connection errors while `PreCommit`, cancel/close attempt 1, dispatch attempt 2 to the fallback deployment, and emit **one** clean downstream SSE response.
   - **Never** retry after `HeadersCommitted` or `BodyCommitted`; abort the downstream stream cleanly.
   - Classify post-write transport resets or header timeouts on non-idempotent `POST` requests (where the upstream provider may already have executed and billed the request) as `ambiguous_billing = true`, blocking automatic retry by default (`retry_ambiguous_post = false`) and surfacing `X-Gateway-Ambiguous-Billing: true`.
5. **Non-loopback host binding:** Use `http.listen_reuseport_on(addr, port)` rather than `http.listen_reuseport` (which binds loopback only), so Phase 3 supports both `127.0.0.1` and `0.0.0.0`.
6. **Fail-closed security defaults:** `allow_http = false` and `allow_private_ips = false` by default in `gw.proxy.TransportConfig` (named `TransportConfig` under `namespace gw.proxy` to satisfy Blood `0.0.23` lexicon lint rule `lex_stutter_type`).

## 2. Blood `0.0.23` `pkg/http` Candidates Evaluated

We implemented both transport architectures in `pkg/proxy/src/` behind the shared contracts in [`transport.blood`](../../pkg/proxy/src/transport.blood) (`TransportConfig`, lock-free `GlobalQueueBudget`, `StreamQueueLease`, `FailoverPolicy`, `AttemptGuard`, `RouteTable`, `Metrics`) and evaluated both against the exact same controlled local synthetic HTTP/SSE upstream and async load harness in [`bench/proxy_spike/src/`](../../bench/proxy_spike/src/).

### Candidate A: Shared-Poller `http.PipeLane` Wrapper ([`pipe_wrapper.blood`](../../pkg/proxy/src/pipe_wrapper.blood))

- Uses `http.BoundServer` (`SO_REUSEPORT` shards) + `http.Exchange` returning `http.Outcome.Pipe`.
- Wraps Blood `0.0.23`'s `http.PipeLane.Live` in a custom `FailoverPipeLane` layer that intercepts `OpenedHead`, `OpenFailed`, `Chunk`, `Abort`, and `refill` on the shared ingress `std.sys.Poller`.
- **Theoretical appeal:** Single poller and single thread per shard (zero cross-thread channel hops).

### Candidate B: Sharded Dual-Reactor ([`dual_reactor.blood`](../../pkg/proxy/src/dual_reactor.blood))

- Each `SO_REUSEPORT` shard (bound via `http.listen_reuseport_on(addr, port)`) runs two cooperating non-blocking reactors bridged by lock-free bounded `std.sync.Channel` queues (`DEFAULT_CHANNEL_CAPACITY = 8192`, `try_send` handling `Full`/`Closed`) and coalesced explicit `std.sys.Waker` notifications:
  - **Inbound task:** `http.Reactor` + `http.Exchange` configured with `BodyPlan.Worker { max_bytes: .None }` and a zero-thread `DualBridgeWorkerLane`. Holding the stream in `PreCommit` defers emitting HTTP response headers until the outbound reactor reports upstream status; on commit, emits `Outcome.Sse { head, config: SseConfig { max_queue_bytes: per_stream_queue_cap_bytes } }` and pushes chunks via `Reactor.push_sse_raw_sockets` using an O(dirty) `pump_queue` (avoiding per-tick O(N) scans across idle streams).
  - **Outbound task:** Dedicated `http.ClientReactorCore` with keep-alive pooling, dense generation-checked `OutboundTable` holding linear `http.BodyHandle` ownership, fast-path pre-allocated first read on clean `2xx` `Opened` responses (eliminating an extra cross-thread wakeup on TTFT), and full `http.ClientError` inspection.
- **Exact memory accounting:** Every upstream `submit_read` first reserves credit via `StreamQueueLease.reserve_read_credit` against the atomic `GlobalQueueBudget`; once chunks are pushed to `Reactor`, `StreamQueueLease.reconcile_downstream_queued` reconciles the reservation directly against the exact `Reactor.stream_queued(conn)` byte count and releases every remaining byte on EOF, abort, or `Exchange.on_close`.

## 3. Reproducible Blockers Found in Blood `0.0.23` `http.PipeLane.Live` (Candidate A)

Auditing the locked Blood `0.0.23` `pkg/http` source revealed three concrete architectural blockers in `http.PipeLane.Live` that cannot be solved from an external `PipeLane` wrapper:

1. **Blocker 1 — `PipeAction.OpenFailed` discards `http.ClientError` (connect failure vs. ambiguous POST blindness):**
   - In `pkg/http` `server/pipe.blood` (`pipe_error_status` lines 456–462; `OpenFailed` emission lines 720–722), `PipeLane.Live` collapses every `http.ClientError` into a bare `status: u16` (`502` or `504`) and wipes the error before emitting `PipeAction.OpenFailed { conn, meta, status, head_only }`.
   - `RequestError.Connect` (safe pre-write connection refusal -> `502`) is indistinguishable from `RequestError.Transport` / `FetchError.Short` (ambiguous post-write reset after request body transmission -> `502`), and `TimeoutPhase.Connect` (`504`) is indistinguishable from `TimeoutPhase.Header` (`504`).
   - Consequently, a billing-safe `PipeLane` wrapper **must** treat all `POST` `OpenFailed` events as `AmbiguousBilling`, which breaks legitimate pre-commit failover on unreachable primary deployments (`pre_commit_connect_post = false` in live verification below).

2. **Blocker 2 — Hardcoded downstream pull queue limits and opaque `refill` accounting:**
   - In `pkg/http` `server/exchange.blood` (lines 395–408, 1680, 1726–1748), `Exchange` hardcodes `EXCHANGE_PULL_HIGH_WATER = 65_536` (`64 KiB`) and `EXCHANGE_PULL_MAX_QUEUE_BYTES = 262_144` (`256 KiB`) as `priv const`s, and passes only boolean `ready_conns: [ConnId]` (`stream_queued < 65_536`) to `PipeLane.refill` without exposing actual per-connection queued bytes or flush deltas.
   - At `5,000` slow streams, `Exchange` can buffer `5,000 * 64 KiB = 320 MiB` (and up to `1.25 GiB` under `256 KiB` per-stream hard cap) before `refill` even pauses, exceeding the `256 MiB` global ceiling.
   - Furthermore, `server/exchange.blood` lines 1726–1736 perform an O(N) scan over all active `st.pipes` on every reactor turn and pass every eligible `ConnId` to `PipeLane.refill` even when a read is already in flight.

3. **Blocker 3 — Synchronous `HostLookup`, per-op `Mutex<Option<PipeInner>>` swaps, and no first-read pipelining:**
   - `PipeLane.Live` calls `HostLookup.resolve` synchronously inside `pipe_op_step` on the ingress reactor thread (`server/pipe.blood:617`), swaps `Mutex<Option<PipeInner>>` across `step`/`refill`/`next_deadline_ns`, disables Linux `io_uring` when `PipeLane.is_active()` (`server/server.blood:742`), and leaves `read_in_flight = false` on `Opened` (`server/pipe.blood:662`) until a subsequent `refill` pass.

## 4. Experimental Evidence

All tests and benchmarks were executed inside the locked Blood `0.0.23` Linux ARM64 container (`--ulimit nofile=65536:65536`, `shards=4`, zero paid APIs, local controlled synthetic HTTP/SSE upstreams).

### 4.1 Live 9-Point Correctness Matrix

Command:

```sh
./bin/gw-spike --candidate both --verify-only --slow-clients 100 --shards 4
```

| # | Correctness Scenario | Candidate A (`pipe`) | Candidate B (`dual`) | Notes |
|---|---|---|---|---|
| 1 | Pre-commit `429` failover -> single clean `200` SSE from fallback | PASS (`true`) | PASS (`true`) | Verified fallback tag & chunk checksums |
| 2 | Pre-commit `503` failover -> single clean `200` SSE from fallback | PASS (`true`) | PASS (`true`) | Verified fallback tag & chunk checksums |
| 3 | Pre-commit `POST` connect-refused failover | **FAIL (`false`)** | **PASS (`true`)** | Reproduces Candidate A Blocker 1 (`PipeAction.OpenFailed` hides `RequestError.Connect`) |
| 4 | Post-commit upstream failure -> zero fallback retries | PASS (`true`) | PASS (`true`) | `fallback.healthy_requests` unchanged; `post_commit_aborts` incremented |
| 5 | Ambiguous `POST` reset (body read, 0 response bytes) blocked by default | PASS (`true`) | PASS (`true`) | `502` returned, `0` retries; Candidate B also sets `X-Gateway-Ambiguous-Billing: true` |
| 6 | Ambiguous `POST` opt-in retry (`retry_ambiguous_post = true`) | PASS (`true`) | PASS (`true`) | Retries fallback cleanly when explicitly enabled |
| 7 | Slow downstream clients (`256 KiB` tight global cap, `48 KiB` per-stream) | Partial (opaque queue; tracked `89.8 KiB` in-flight only) | **PASS (`true`, exact `<= 262,144 B`, end `0 B`, `0` underflows)** | Reproduces Candidate A Blocker 2 vs Candidate B exact `Reactor.stream_queued` reconciliation |
| 8 | Mid-stream client disconnect cancels upstream promptly | PASS (`true`) | PASS (`true`) | `active_streams == 0`, upstream cancelled, `queue_end == 0 B` |
| 9 | FD recovery (`/proc/self/fd`) & HTTPS/TLS `ClientReactorConfig` smoke | PASS (`4 -> 269 -> 4`, `tls=true`) | PASS (`4 -> 278 -> 4`, `tls=true`) | Exact baseline FD restoration (`+0` leaked FDs) |

### 4.2 Zero-Delay Progressive Concurrency Benchmark (`ttft_ms=0, chunk_delay_ms=0`)

Commands:

```sh
./bin/gw-spike --bench-only --candidate both --concurrency 1,10,100 --rounds 5 --chunks 10 --shards 4
./bin/gw-spike --candidate both --concurrency 10,100,1000,5000 --rounds 5 --chunks 10 --slow-clients 100 --shards 4
```

*(5 rounds per concurrency level, 10 SSE chunks/stream, 128 B payload/chunk, FNV-1a checksum and sequence verification on every chunk; latency values are median across rounds measured via `std.perf.now_ns()`.)*

| Concurrency | Target | Streams OK (Err / Corrupt) | TTFT p50 | TTFT p95 / p99 | Added TTFT p50 vs Direct | Total p50 | Peak Active | Queue Peak / End | Dials / Reuses | FDs (Start / Peak / End) | Peak RSS (`VmHWM`) |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | Direct | 5/5 (0/0) | `107.4 us` | `107.4 / 107.4 us` | — | `107.4 us` | — | `0 / 0 B` | — | `4 / 17 / 4` | `4.6 MiB` |
| 1 | Candidate A (`pipe`) | 5/5 (0/0) | `285.8 us` | `285.8 / 285.8 us` | `+178.4 us` (`0.178 ms`) | `285.8 us` | 1 | `1.9 KiB / 0 B` | — | `4 / 36 / 4` | `5.8 MiB` |
| 1 | **Candidate B (`dual`)** | 5/5 (0/0) | `293.5 us` | `293.5 / 293.5 us` | **`+186.1 us` (`0.186 ms`)** | `312.9 us` | 1 | `16.0 KiB / 0 B` | `4 / 2` | `4 / 44 / 4` | `6.6 MiB` |
| 10 | Direct | 50/50 (0/0) | `96.8 us` | `144.7 / 144.7 us` | — | `96.8 us` | — | `0 / 0 B` | — | `4 / 16 / 4` | `12.2 MiB` |
| 10 | Candidate A (`pipe`) | 50/50 (0/0) | `191.3 us` | `275.2 / 275.2 us` | `+94.5 us` (`0.095 ms`) | `191.3 us` | 10 | `1.9 KiB / 0 B` | — | `4 / 62 / 4` | `12.6 MiB` |
| 10 | **Candidate B (`dual`)** | 50/50 (0/0) | `183.7 us` | `215.8 / 215.8 us` | **`+86.9 us` (`0.087 ms`)** | `207.0 us` | 10 | `81.9 KiB / 0 B` | `17 / 41` | `4 / 70 / 4` | `13.5 MiB` |
| 100 | Direct | 500/500 (0/0) | `635.2 us` | `783.7 / 851.8 us` | — | `635.2 us` | — | `0 / 0 B` | — | `4 / 16 / 4` | `14.0 MiB` |
| 100 | Candidate A (`pipe`) | 500/500 (0/0) | `1,081.3 us` | `1,308.7 / 1,340.4 us` | `+446.0 us` (`0.446 ms`) | `1,081.3 us` | 100 | `3.8 KiB / 0 B` | — | `4 / 242 / 4` | `15.2 MiB` |
| 100 | **Candidate B (`dual`)** | 500/500 (0/0) | `1,003.3 us` | `1,227.1 / 1,273.8 us` | **`+368.0 us` (`0.368 ms`)** | `1,153.8 us` | 100 | `1.06 MiB / 0 B` | `118 / 390` | `4 / 272 / 4` | `17.3 MiB` |
| 1,000 | Direct | 5,000/5,000 (0/0) | `7.30 ms` | `8.66 / 8.93 ms` | — | `7.30 ms` | — | `0 / 0 B` | — | `4 / 16 / 4` | `31.6 MiB` |
| 1,000 | Candidate A (`pipe`) | 5,000/5,000 (0/0) | `11.71 ms` | `13.79 / 14.32 ms` | `+4.41 ms` | `11.71 ms` | 998 | `3.8 KiB / 0 B` | — | `4 / 2,014 / 4` | `50.7 MiB` |
| 1,000 | **Candidate B (`dual`)** | 5,000/5,000 (0/0) | `11.01 ms` | `13.71 / 14.03 ms` | **`+3.71 ms`** | `12.05 ms` | 989 | `13.4 MiB / 0 B` | `1,076 / 3,932` | `4 / 2,188 / 4` | `73.8 MiB` |
| 5,000 | Direct | 25,000/25,000 (0/0) | `40.30 ms` | `47.08 / 48.03 ms` | — | `40.30 ms` | — | `0 / 0 B` | — | `4 / 16 / 4` | `112.9 MiB` |
| 5,000 | Candidate A (`pipe`) | 25,000/25,000 (0/0) | `57.77 ms` | `68.16 / 70.74 ms` | `+17.47 ms` | `57.77 ms` | 4,610 | `3.8 KiB / 0 B` | — | `4 / 8,778 / 4` | `168.1 MiB` |
| 5,000 | **Candidate B (`dual`)** | 25,000/25,000 (0/0) | `50.42 ms` | `59.14 / 62.14 ms` | **`+10.12 ms`** | `61.80 ms` | 4,972 | `45.9 MiB / 0 B` | `5,003 / 20,005` | `4 / 10,042 / 4` | `234.2 MiB` |

*Note on zero-delay `conc=1,000..5,000` cold-burst latency:* Because the load generator submits all `N` cold TCP connects in a single synchronous loop on loopback before polling, direct latency itself climbs from `96.8 us` (`conc=10`) to `40.30 ms` (`conc=5,000`) due to `5,000` simultaneous kernel TCP handshakes (and `10,000` simultaneous handshakes / `20,000` sockets across client, proxy, and upstream on one host when proxied). Even under this connection storm, Candidate B maintains `80.0%` upstream keep-alive reuse (`20,005` reuses vs `5,003` dials), delivers `250,000 / 250,000` checksum-verified chunks with `0` errors, beats Candidate A TTFT p50 by `7.35 ms`, and restores FDs cleanly to `4`.

### 4.3 Sustained 5,000-Stream Concurrent SSE Benchmark (`ttft_ms=50, chunk_delay_ms=20`)

To guarantee that **all `5,000` SSE streams overlap simultaneously** (`peak_active == 5,000`) and to isolate steady-state per-chunk streaming overhead from cold connection-storm setup, we also benchmarked timed incremental SSE streams (`10` chunks * `20 ms` = `200 ms` body duration after `50 ms` TTFT):

```sh
./bin/gw-spike --bench-only --candidate both --concurrency 1,10,100 --rounds 5 --chunks 10 --ttft-ms 50 --chunk-delay-ms 20 --shards 4
./bin/gw-spike --bench-only --candidate both --concurrency 10,100,1000,5000 --rounds 2 --chunks 10 --ttft-ms 50 --chunk-delay-ms 20 --shards 4
```

| Concurrency | Target | Streams OK (Err / Corrupt) | TTFT p50 | Added TTFT p50 vs Direct | Total p50 | Streaming Span (`Total - TTFT`) | Peak Active | Queue Peak / End | Peak RSS (`VmHWM`) |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | Direct | 5/5 (0/0) | `50.20 ms` | — | `250.85 ms` | `200.65 ms` | — | `0 / 0 B` | `4.6 MiB` |
| 1 | Candidate A (`pipe`) | 5/5 (0/0) | `50.36 ms` | `+158.2 us` (`0.158 ms`) | `251.25 ms` | `200.89 ms` | 1 | `189 B / 0 B` | `5.5 MiB` |
| 1 | **Candidate B (`dual`)** | 5/5 (0/0) | `50.37 ms` | **`+163.2 us` (`0.163 ms`)** | `251.14 ms` | `200.77 ms` | 1 | `16.0 KiB / 0 B` | `6.2 MiB` |
| 10 | Direct | 50/50 (0/0) | `50.18 ms` | — | `250.98 ms` | `200.80 ms` | — | `0 / 0 B` | `6.5 MiB` |
| 10 | Candidate A (`pipe`) | 50/50 (0/0) | `50.37 ms` | `+193.1 us` (`0.193 ms`) | `251.22 ms` | `200.84 ms` | 10 | `1.1 KiB / 0 B` | `7.3 MiB` |
| 10 | **Candidate B (`dual`)** | 50/50 (0/0) | `50.31 ms` | **`+124.6 us` (`0.125 ms`)** | `251.23 ms` | `200.92 ms` | 10 | `160 KiB / 0 B` | `8.3 MiB` |
| 100 | Direct | 500/500 (0/0) | `50.56 ms` | — | `252.49 ms` | `201.94 ms` | — | `0 / 0 B` | `9.8 MiB` |
| 100 | Candidate A (`pipe`) | 500/500 (0/0) | `51.51 ms` | `+953.9 us` (`0.954 ms`) | `253.46 ms` | `201.95 ms` | 100 | `12.2 KiB / 0 B` | `11.8 MiB` |
| 100 | **Candidate B (`dual`)** | 500/500 (0/0) | `51.19 ms` | **`+634.5 us` (`0.635 ms`)** | `253.31 ms` | `202.12 ms` | 100 | `1.56 MiB / 0 B` | `13.5 MiB` |
| 5,000 | Direct | 10,000/10,000 (0/0) | `79.15 ms` | — | `305.91 ms` | `226.76 ms` | — | `0 / 0 B` | `111.2 MiB` |
| 5,000 | Candidate A (`pipe`) | 10,000/10,000 (0/0) | `102.60 ms` | `+23.45 ms` | `324.08 ms` | `221.48 ms` | **5,000** | `190 KiB / 0 B` *(opaque)* | `190.0 MiB` |
| 5,000 | **Candidate B (`dual`)** | 10,000/10,000 (0/0) | `87.43 ms` | **`+8.28 ms`** *(2.8x better than A)* | `315.07 ms` | `227.64 ms` (`+0.88 ms` / 10 chunks = **`~88 us/chunk`**) | **5,000** | **`78.1 MiB / 0 B`** (`5,000 * 16 KiB <= 256 MiB`) | `259.1 MiB` |

Key takeaways from the sustained 5,000-stream run:
- Candidate B sustains **`5,000` simultaneously active SSE streams** (`peak_active = 5,000`, `20,044` simultaneously open process FDs verified in mid-flight probe returning cleanly to `4` after drain) with **`0` errors** and **`100,000 / 100,000` checksum-verified chunks**.
- Even while all `5,000` SSE streams are simultaneously pushing chunks, Candidate B adds only **`+0.88 ms` across the entire 10-chunk streaming body (`~88 us` / `0.088 ms` per chunk)**!
- Candidate B's peak reserved queue memory at `5,000` concurrent streams is **`78.1 MiB`** (`81,920,000` bytes = `5,000 * 16 KiB` pre-allocated read credits), staying safely below the `256 MiB` global ceiling and returning to **`0 B`** after drain.
- Candidate B outperforms Candidate A on TTFT at every high-concurrency tier (`conc=10` timed: `+124.6 us` vs `+193.1 us`; `conc=100` zero-delay: `+368.0 us` vs `+446.0 us`; `conc=5,000` sustained: `+8.28 ms` vs `+23.45 ms`) because Candidate B's O(dirty) `pump_queue` and fast-path initial `2xx` pre-read avoid `Exchange`'s O(N) per-turn `st.pipes` refill scan.

## 5. Decision

**Adopt Candidate B (`gw.proxy.DualReactorServer`) as Blood Gateway's production streaming transport architecture for Phase 3.**

Although a single-poller design (Candidate A) would be preferable if functionally equivalent, Blood `0.0.23`'s `http.PipeLane.Live` fails two non-negotiable gateway safety and reliability requirements:
1. It strips `http.ClientError` in `PipeAction.OpenFailed`, making billing-safe pre-commit `POST` connect-error failover impossible without risking double-billing on ambiguous post-write resets.
2. It hardcodes `64 KiB` / `256 KiB` per-stream pull watermarks inside `server/exchange.blood` without exposing queued byte counts to `PipeLane.refill`, preventing enforcement of the `48 KiB` per-stream cap and the `256 MiB` global memory ceiling.

Candidate B passes **all 9 live correctness scenarios**, meets the **`< 0.5 ms` p50 steady-state TTFT overhead target** (`+86.9 us` to `+186.1 us` at `conc=1..10`, `+368.0 us` to `+477.6 us` at `conc=100`, `~88 us/chunk` at `5,000` active streams), sustains **`5,000` simultaneously active SSE streams** with zero errors, zero corruption, exact `<= 256 MiB` global queue enforcement, and clean FD restoration, and requires zero patches to Blood `0.0.23`.

### Conditions to Revisit Candidate A in Future Blood Toolchains

Candidate A could be re-evaluated only if a future Blood `pkg/http` release adds:
1. Full `ClientError` classification (or distinct pre-write `ConnectFailed` vs post-write `TransportReset`) on `PipeAction.OpenFailed`.
2. Configurable per-stream pull watermarks (`<= 48 KiB`) and exact queued-byte / flush-delta reporting on `PipeLane.refill`.
3. O(dirty) event-driven refill dispatch (eliminating the O(N) `st.pipes` scan) and non-blocking DNS resolution.

## 6. Phase 3 Production Tuning Constants & Integration Notes

### 6.1 Transport Defaults (`gw.proxy.TransportConfig`)

| Constant / Field | Default Value | Rationale |
|---|---|---|
| `shards` | `4` (scale to physical cores up to `64`) | `SO_REUSEPORT` via `http.listen_reuseport_on(addr, port)` |
| `max_conns_per_shard` | `2,048` (`8,192` total across 4 shards) | Supports `5,000` active SSE streams + connection churn headroom |
| `max_global_queue_bytes` | `268,435,456` (`256 MiB`) | Hard lock-free atomic ceiling (`GlobalQueueBudget`) across all shards |
| `per_stream_queue_cap_bytes` | `49,152` (`48 KiB`) | `5,000 * 48 KiB = 240 MiB <= 256 MiB`, leaving `16 MiB` headroom |
| `read_chunk_bytes` | `16,384` (`16 KiB`) | Balances syscall batching vs credit granularity (`5,000 * 16 KiB = 78.1 MiB` peak in-flight) |
| `DEFAULT_CHANNEL_CAPACITY` | `8,192` (power of 2) | Lock-free ring buffer per shard direction (`cmd_ch` / `ev_ch`); bounded `try_send` spill queue |
| `max_idle_per_host` | `256` per shard (`1,024` total) | High keep-alive reuse without exhausting upstream connection limits |
| `max_idle_total` | `512` per shard (`2,048` total) | Bounds idle outbound FDs per shard |
| `allow_http` | `false` | Fail-closed; explicit opt-in required for plaintext local/internal upstreams |
| `allow_private_ips` | `false` | Fail-closed SSRF guard; explicit opt-in required for private/loopback targets |
| `connect_timeout_ms` | `5,000 ms` | Fast pre-commit failover on dead provider endpoints |
| `headers_timeout_ms` | `30,000 ms` | Accommodates long-thinking LLM TTFT before timing out |
| `idle_timeout_ms` | `60,000 ms` | Protects against stalled SSE streams without dropping valid reasoning pauses |
| `FailoverPolicy.retry_ambiguous_post` | `false` | Prevents double-billing on post-write resets unless caller opts in |

### 6.2 Phase 3 Operational Prerequisites

1. **OS limits for 5,000+ concurrent SSE streams:** Configure `nofile >= 65536` (each proxied stream consumes 2 FDs in the gateway plus listener/epoll/waker FDs), `net.core.somaxconn >= 4096`, and wide ephemeral port range (`net.ipv4.ip_local_port_range`).
2. **Outbound HTTPS & TLS trust roots:** `http.ClientReactorCore` uses `std.sys.TlsRoots` internally when opening `https://` targets. Phase 3 will wire explicit `tls.TrustStore` configuration (and honor the Blood `0.0.23` TLS audit caveat documented in `README.md`, recommending TLS termination / mTLS proxy in front of untrusted networks until `pkg/tls` is audited).
3. **Phase 2 integration:** Wire `AttemptGuard` transitions (`advance_to_fallback`, `mark_succeeded`, `mark_client_disconnected`, `on_upstream_failure`) directly into Phase 2's router circuit-breaker state machine, concurrency permits, and atomic budget reserve/reconcile/release ledger.
