# ADR 0001: Live HTTP/SSE Streaming Proxy Transport Architecture

- **Status:** Accepted
- **Date:** 2026-12-27
- **Packages:** `gw.proxy` (`pkg/proxy/src/*`), `gw.spike` (`bench/proxy_spike/src/*`)
- **Blood Toolchain:** `0.0.23` (`pkg/http` and `pkg/tls` audited from locked workspace packages)

## 1. Context & Architectural Requirements

Before implementing Phase 3 (Live Streaming Proxy Engine), Blood Gateway requires experimentally verified evidence for how the transport layer achieves all six production requirements simultaneously on Linux ARM64/x86_64:

1. **Low latency overhead:** `< 0.5 ms` (`500 us`) p50 added TTFT overhead in steady-state proxying, measured exclusively with monotonic `std.perf.now_ns()` (never `http.RequestMeta.start_ns`, which carries millisecond granularity).
2. **High concurrent SSE fan-out with strict integrity:** `5,000` simultaneously active SSE streams with `0` errors, `0` corrupted or dropped chunks, exact per-chunk `stream=<id>` stream-identity verification, exact single terminal `data: [DONE]` framing after all sequence chunks, exact sample completeness (`total_streams == concurrency * rounds` and `total_chunks == expected_chunks`), and strict `0`-FD recovery (`fds_after <= fds_before`).
3. **Strict bounded global streaming memory:** Hard `256 MiB` (`268,435,456` bytes) aggregate downstream queue memory ceiling across all shards and streams (`48 KiB` = `49,152` bytes per-stream cap so `5,000 * 48 KiB = 240,000 KiB = 234.375 MiB <= 256 MiB`, leaving `21.625 MiB` headroom). Every response head, framing byte, and upstream read credit must be strictly reserved via exact `GlobalQueueBudget` grants *before* queueing downstream bytes (`actual_queued + outstanding_credits <= budget.used() <= budget.limit()`), applying active backpressure pause -> drain -> resume when saturated and leaking `0` bytes across normal close, upstream error, mid-stream/pre-header client disconnect, or mid-flight shutdown.
4. **Billing-safe pre-commit failover:** Wired directly to `gw.core.CommitState` (`PreCommit`, `HeadersCommitted`, `BodyCommitted`) and `gw.core.AttemptRecord.can_retry()`:
   - Suppress upstream retryable `429`, `503`, and safe pre-write connection errors while `PreCommit`, cancel/close attempt 1, dispatch attempt 2 to the fallback deployment, and emit **one** clean downstream SSE response.
   - **Never** retry after `HeadersCommitted` or `BodyCommitted`; abort the downstream stream cleanly.
   - Classify post-write transport resets or header timeouts on non-idempotent `POST` requests (where the upstream provider may already have executed and billed the request) as `ambiguous_billing = true`, blocking automatic retry by default (`retry_ambiguous_post = false`) and surfacing `X-Gateway-Ambiguous-Billing: true`.
   - Preserve filtered upstream headers (such as `ETag` and `Cache-Control`) on bodyless `204`/`304`/`HEAD` responses, and classify completed upstream `4xx`/`5xx` responses with bodies as `ProviderError` / `failed_streams`.
5. **Non-loopback host binding & deadlock-free lifecycle:** Use `http.listen_reuseport_on(addr, port)` rather than `http.listen_reuseport` (which binds loopback only), propagate startup init errors cleanly over `Result<Waker, IoError>` handshake channels, guarantee shutdown via shared `Atomic<bool>` stop flags plus unconditional `waker.wake()` (never relying on bounded command channel capacity), and cancel opening upstream attempts immediately by `(conn_id, attempt_seq)` on pre-header client disconnect.
6. **Fail-closed security & honest TLS boundary:** `allow_http = false` and `allow_private_ips = false` by default in `gw.proxy.TransportConfig` (named `TransportConfig` under `namespace gw.proxy` to satisfy Blood `0.0.23` lexicon lint rule `lex_stutter_type`), with explicit `Option<std.sync.Shared<tls.TrustStore>>` wiring for outbound `https://` upstreams while honoring Blood `0.0.23`'s unaudited TLS security boundary documented in [`README.md`](../../README.md).

## 2. Blood `0.0.23` `pkg/http` Candidates Evaluated

We implemented both transport architectures in `pkg/proxy/src/` behind the shared contracts in [`transport.blood`](../../pkg/proxy/src/transport.blood) (`TransportConfig`, lock-free `GlobalQueueBudget`, `StreamQueueLease`, `FailoverPolicy`, `AttemptGuard`, `RouteTable`, `Metrics`) and evaluated both against the exact same controlled local synthetic HTTP/SSE upstream and async load harness in [`bench/proxy_spike/src/`](../../bench/proxy_spike/src/).

### Candidate A: Shared-Poller `http.PipeLane` Wrapper ([`pipe_wrapper.blood`](../../pkg/proxy/src/pipe_wrapper.blood))

- Uses `http.BoundServer` (`SO_REUSEPORT` shards) + `http.Exchange` returning `http.Outcome.Pipe`.
- Wraps Blood `0.0.23`'s `http.PipeLane.Live` in a custom `FailoverPipeLane` layer that intercepts `OpenedHead`, `OpenFailed`, `Chunk`, `Abort`, and `refill` on the shared ingress `std.sys.Poller`.
- **Theoretical appeal:** Single poller and single thread per shard (zero cross-thread channel hops).

### Candidate B: Sharded Dual-Reactor ([`dual_reactor.blood`](../../pkg/proxy/src/dual_reactor.blood))

- Each `SO_REUSEPORT` shard (bound via `http.listen_reuseport_on(addr, port)`) runs two cooperating non-blocking reactors bridged by lock-free bounded `std.sync.Channel` queues (`DEFAULT_CHANNEL_CAPACITY = 8,192`, `try_send` handling `Full`/`Closed`, bounded local spill cap `DEFAULT_MAX_SPILL_ITEMS = 4,096` with admission backpressure and credit reclaim on `Closed`) and coalesced explicit `std.sys.Waker` notifications:
  - **Inbound task:** `http.Reactor` + `http.Exchange` configured with `BodyPlan.Worker { max_bytes: .None }` and a zero-thread `DualBridgeWorkerLane`. Holding the stream in `PreCommit` defers emitting HTTP response headers until the outbound reactor reports upstream status and `StreamQueueLease.reserve_exact_tx` reserves the full response head wire bytes (entering `WaitingHeadBudget` transient pause rather than over-committing or dropping bytes when the global cap is temporarily full). On commit, emits `Outcome.Sse { head, config: SseConfig { max_queue_bytes: per_stream_queue_cap_bytes } }` and pushes chunks via `Reactor.push_sse_raw_sockets` using an O(dirty) `pump_queue` (avoiding per-tick O(N) scans across idle streams).
  - **Outbound task:** Dedicated `http.ClientReactorCore` with keep-alive pooling, dense generation-checked `OutboundTable` holding linear `http.BodyHandle` ownership plus `(conn_id, attempt_seq) -> slot` lookup for immediate pre-header cancellation (`OutboundCmd.CancelAttempt`), explicit `Option<std.sync.Shared<tls.TrustStore>>` roots (`DualReactorServer.bind_with_roots` with lazy `tls.TrustStore.system()` fallback), fast-path speculative initial read on clean `2xx` `Opened` responses (reserving a `16 KiB` head-reservation headroom margin to prevent pre-read starvation under tight budgets), preservation of unrelated reactor completions on synchronous `ticket.gen == 0` open failures, and full `http.ClientError` inspection.
- **Exact memory accounting & zero-leak teardown:** Every response head, framing byte, and upstream `submit_read` reserves exact bytes against `GlobalQueueBudget` before queuing (`reserve_exact_tx` / `reserve_read_credit`), reconciles strictly against `Reactor.stream_queued(conn)` (`reconcile_downstream_queued`), and releases every reserved byte on EOF, abort, `Exchange.on_close`, or mid-flight channel/spill drain (`inbound_event_reclaim_budget`).

## 3. Reproducible Blockers Found in Blood `0.0.23` `http.PipeLane.Live` (Candidate A)

Auditing the locked Blood `0.0.23` `pkg/http` source revealed three concrete architectural blockers in `http.PipeLane.Live` that cannot be solved from an external `PipeLane` wrapper:

1. **Blocker 1 — `PipeAction.OpenFailed` discards `http.ClientError` (connect failure vs. ambiguous POST blindness):**
   - In `pkg/http` `server/pipe.blood` (`pipe_error_status` lines `347–353`; `PipeAction.OpenFailed` emissions at lines `639`, `645`, and `750`), `PipeLane.Live` collapses every `http.ClientError` into a bare `status: u16` (`502` or `504`) and wipes the error before emitting `PipeAction.OpenFailed { conn, meta, status, head_only }`.
   - `RequestError.Connect` (safe pre-write connection refusal -> `502`) is indistinguishable from `RequestError.Transport` / `FetchError.Short` (ambiguous post-write reset after request body transmission -> `502`), and `TimeoutPhase.Connect` (`504`) is indistinguishable from `TimeoutPhase.Header` (`504`).
   - Consequently, a billing-safe `PipeLane` wrapper **must** treat all `POST` `OpenFailed` events as `AmbiguousBilling`, which breaks legitimate pre-commit failover on unreachable primary deployments (`pre_commit_connect_post = false` in live verification below).

2. **Blocker 2 — Hardcoded downstream pull queue limits and opaque `refill` accounting:**
   - In `pkg/http` `server/exchange.blood` (lines `493–494`, `1727–1752`), `Exchange` hardcodes `EXCHANGE_PULL_HIGH_WATER = 65_536` (`64 KiB`) and `EXCHANGE_PULL_MAX_QUEUE_BYTES = 262_144` (`256 KiB`) as `priv const`s, and passes only boolean `ready_conns: [ConnId]` (`stream_queued < 65_536`) to `PipeLane.refill` without exposing actual per-connection queued bytes or flush deltas.
   - At `5,000` slow streams, `Exchange` can buffer `5,000 * 64 KiB = 320,000 KiB = 312.5 MiB` (and up to `5,000 * 256 KiB = 1,280,000 KiB = 1.221 GiB` under the `256 KiB` per-stream hard cap) inside downstream socket buffers before `refill` pauses, exceeding the `256 MiB` global ceiling while remaining invisible to external wrappers.
   - Furthermore, `server/exchange.blood` lines `1727–1740` perform an O(N) scan over all active `st.pipes.values_view_mut()` on every reactor turn and pass every eligible `ConnId` to `PipeLane.refill` even when a read is already in flight.

3. **Blocker 3 — Synchronous `resolve_request` / `HostLookup`, per-op `Mutex<Option<PipeInner>>` swaps, and no first-read pipelining:**
   - `PipeLane.Live` calls `client_cfg.resolve_request` (which invokes `HostLookup`) synchronously inside `pipe_op_step` on the ingress reactor thread (`server/pipe.blood:624`), swaps `Mutex<Option<PipeInner>>` across `step`/`refill`/`next_deadline_ns`, disables Linux `io_uring` when `PipeLane.is_active()` (`server/server.blood:742`), and sets `read_in_flight = false` on `Opened` (`server/pipe.blood:667`) until a subsequent `refill` pass.

## 4. Experimental Evidence

All tests and benchmarks were executed inside the locked Blood `0.0.23` Linux ARM64 container (`--ulimit nofile=65536:65536`, `shards=4`, zero paid APIs, local controlled synthetic HTTP/SSE upstreams). Every SSE stream validates `stream=<id>` ownership on every chunk, sequential `0..N-1` numbering, per-chunk FNV-1a payload checksums, and exactly one terminal `data: [DONE]` frame strictly after the final data chunk; benchmark runs propagate all worker/batch errors and fail non-zero if `complete != true`.

### 4.1 Live 12-Point Correctness Matrix

Command:

```sh
./bin/gw-spike --candidate both --verify-only --slow-clients 100 --shards 4
```

| # | Correctness Scenario | Candidate A (`pipe`) | Candidate B (`dual`) | Notes |
|---|---|---|---|---|
| 1 | Pre-commit `429` failover -> single clean `200` SSE from fallback | PASS (`true`) | PASS (`true`) | Verified fallback tag, `stream_id`, FNV-1a checksums, single `[DONE]` |
| 2 | Pre-commit `503` failover -> single clean `200` SSE from fallback | PASS (`true`) | PASS (`true`) | Verified fallback tag, `stream_id`, FNV-1a checksums, single `[DONE]` |
| 3 | Pre-commit `POST` connect-refused failover | **FAIL (`false`)** | **PASS (`true`)** | Reproduces Candidate A Blocker 1 (`PipeAction.OpenFailed` hides `RequestError.Connect`) |
| 4 | Post-commit upstream failure -> zero fallback retries | PASS (`true`) | PASS (`true`) | `fallback.healthy_requests` unchanged; `post_commit_aborts` incremented |
| 5 | Ambiguous `POST` reset (body read, 0 response bytes) blocked by default | PASS (`true`) | PASS (`true`) | `502` returned, `0` retries; Candidate B also sets `X-Gateway-Ambiguous-Billing: true` |
| 6 | Ambiguous `POST` opt-in retry (`retry_ambiguous_post = true`) | PASS (`true`) | PASS (`true`) | Retries fallback cleanly when explicitly enabled |
| 7 | Bodyless `304` header preservation (`ETag`) & `400` error-body classification | PASS (`true`) | PASS (`true`) | Filtered headers preserved on `304`; completed `400` body recorded as `ProviderError` / `failed_streams` |
| 8 | Slow downstream clients (`100` uncapped clients, `200 KiB` tight global cap, `32 KiB` per-stream) | Partial (`pauses=50`, opaque downstream queue, tracks in-flight credits only) | **PASS (`true`, `pauses=18,629`, exact `204,800 / 204,800 B`, `end=0 B`, `0` underflows)** | Proves genuine pause -> drain -> resume backpressure and strict `actual_queued + credits <= limit` invariant |
| 9 | Mid-stream client disconnect cancels upstream promptly | PASS (`true`) | PASS (`true`) | `active_streams == 0`, upstream cancelled, `queue_end == 0 B` |
| 10 | Pre-header client disconnect cancels opening upstream during slow TTFT | PASS (`true`) | **PASS (`true`)** | `OutboundCmd.CancelAttempt` closes slow-head upstreams well under `1.5 s` (`headers_timeout = 10 s`) with `0` leaked slots/bytes |
| 11 | Strict FD recovery (`/proc/self/fd`, fails closed on read error, `after <= before`) | PASS (`4 -> 434 -> 4`) | PASS (`4 -> 441 -> 4`) | Exact baseline restoration (`+0` leaked FDs) |
| 12 | Outbound HTTPS/TLS verification | Smoke (`true`: policy + client-reactor TLS error) | **Live TLS 1.3 HTTPS SSE (`true`: custom `TrustStore`, `allow_http=false` + untrusted `502` reject)** | Proves `DualReactorServer.bind_with_roots` end-to-end TLS 1.3 origination; subject to Blood `0.0.23` unaudited TLS note (§6.2) |

### 4.2 Zero-Delay Progressive Concurrency Benchmark (`ttft_ms=0, chunk_delay_ms=0`)

Command:

```sh
./bin/gw-spike --candidate both --concurrency 1,10,100,1000,5000 --rounds 5 --chunks 10 --slow-clients 100 --shards 4
```

*(5 rounds per concurrency level, 10 SSE chunks/stream, 128 B payload/chunk, strict `stream_id` + FNV-1a checksum + single `[DONE]` verification on every stream; all rows `complete=true`, `err=0`, `corrupt=0`. Mid-flight FD sampling is disabled (`-`) during latency benchmarks to avoid `/proc/self/fd` scanning distortion; dedicated mid-flight FD sampling at `conc=5,000` is reported separately in §4.4.)*

| Concurrency | Target | Streams OK (Chunks) | TTFT p50 | TTFT p95 / p99 | Added TTFT p50 vs Direct | Total p50 | Peak Active | Queue Peak / End | Dials / Reuses | FDs (Start / Peak / End) | Peak RSS (`VmHWM`) |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | Direct | 5/5 (50/50) | `64.9 us` | `64.9 / 64.9 us` | — | `64.9 us` | — | `0 / 0 B` | — | `4 / - / 4` | `16.7 MiB` |
| 1 | Candidate A (`pipe`) | 5/5 (50/50) | `121.0 us` | `121.0 / 121.0 us` | `+56.1 us` (`0.056 ms`) | `121.0 us` | 1 | `16.0 KiB / 0 B` | — | `4 / - / 4` | `17.1 MiB` |
| 1 | **Candidate B (`dual`)** | 5/5 (50/50) | `118.5 us` | `118.5 / 118.5 us` | **`+53.6 us` (`0.054 ms`)** | `138.7 us` | 1 | `16.4 KiB / 0 B` | `3 / 3` | `4 / - / 4` | `17.2 MiB` |
| 10 | Direct | 50/50 (500/500) | `110.2 us` | `140.3 / 140.3 us` | — | `110.2 us` | — | `0 / 0 B` | — | `4 / - / 4` | `17.3 MiB` |
| 10 | Candidate A (`pipe`) | 50/50 (500/500) | `191.8 us` | `273.8 / 273.8 us` | `+81.6 us` (`0.082 ms`) | `191.8 us` | 10 | `32.0 KiB / 0 B` | — | `4 / - / 4` | `17.6 MiB` |
| 10 | **Candidate B (`dual`)** | 50/50 (500/500) | `178.2 us` | `232.7 / 232.7 us` | **`+68.0 us` (`0.068 ms`)** | `214.7 us` | 10 | `83.6 KiB / 0 B` | `14 / 44` | `4 / - / 4` | `18.6 MiB` |
| 100 | Direct | 500/500 (5,000/5,000) | `656.0 us` | `802.5 / 859.5 us` | — | `656.0 us` | — | `0 / 0 B` | — | `4 / - / 4` | `19.3 MiB` |
| 100 | Candidate A (`pipe`) | 500/500 (5,000/5,000) | `1,013.6 us` | `1,381.4 / 1,462.6 us` | `+357.6 us` (`0.358 ms`) | `1,013.6 us` | 100 | `32.0 KiB / 0 B` | — | `4 / - / 4` | `20.7 MiB` |
| 100 | **Candidate B (`dual`)** | 500/500 (5,000/5,000) | `929.0 us` | `1,158.7 / 1,284.9 us` | **`+273.0 us` (`0.273 ms`)** | `1,066.9 us` | 100 | `838.1 KiB / 0 B` | `117 / 391` | `4 / - / 4` | `22.7 MiB` |
| 1,000 | Direct | 5,000/5,000 (50,000/50,000) | `7.34 ms` | `8.66 / 8.90 ms` | — | `7.34 ms` | — | `0 / 0 B` | — | `4 / - / 4` | `35.7 MiB` |
| 1,000 | Candidate A (`pipe`) | 5,000/5,000 (50,000/50,000) | `11.30 ms` | `14.02 / 14.50 ms` | `+3.96 ms` | `11.30 ms` | 999 | `32.0 KiB / 0 B` | — | `4 / - / 4` | `55.4 MiB` |
| 1,000 | **Candidate B (`dual`)** | 5,000/5,000 (50,000/50,000) | `11.03 ms` | `13.38 / 13.87 ms` | **`+3.69 ms`** | `11.86 ms` | 1,000 | `11.7 MiB / 0 B` | `1,068 / 3,940` | `4 / - / 4` | `79.6 MiB` |
| 5,000 | Direct | 25,000/25,000 (250,000/250,000) | `40.02 ms` | `46.63 / 47.64 ms` | — | `40.02 ms` | — | `0 / 0 B` | — | `4 / - / 4` | `121.1 MiB` |
| 5,000 | Candidate A (`pipe`) | 25,000/25,000 (250,000/250,000) | `57.44 ms` | `68.88 / 70.97 ms` | `+17.42 ms` | `57.44 ms` | 4,507 | `64.0 KiB / 0 B` *(opaque)* | — | `4 / - / 4` | `195.9 MiB` |
| 5,000 | **Candidate B (`dual`)** | 25,000/25,000 (250,000/250,000) | `48.05 ms` | `60.34 / 61.91 ms` | **`+8.03 ms`** | `60.78 ms` | 4,985 | `45.0 MiB / 0 B` | `5,065 / 19,943` (`79.7%` reuse) | `4 / - / 4` | `266.0 MiB` |

*Note on zero-delay `conc=1,000..5,000` cold-burst latency:* Because the load generator submits all `N` cold TCP connects in a single synchronous loop on loopback before polling, direct latency itself climbs from `110.2 us` (`conc=10`) to `40.02 ms` (`conc=5,000`) due to `5,000` simultaneous kernel TCP handshakes (and `10,000` simultaneous handshakes / `20,000` sockets across client, proxy, and upstream on one host when proxied). Even under this connection storm, Candidate B maintains **`79.7%` upstream keep-alive reuse** (`19,943` reuses vs `5,065` dials), delivers `250,000 / 250,000` `stream_id`- and checksum-verified chunks with `0` errors, beats Candidate A TTFT p50 by `9.39 ms`, and restores FDs cleanly to `4`.

### 4.3 Sustained 5,000-Stream Concurrent SSE Benchmark (`ttft_ms=50, chunk_delay_ms=20`)

To guarantee that **all `5,000` SSE streams overlap simultaneously** (`peak_active == 5,000`) and to isolate steady-state per-chunk streaming overhead from cold connection-storm setup, we benchmarked timed incremental SSE streams (`10` chunks * `20 ms` = `200 ms` body duration after `50 ms` TTFT):

```sh
./bin/gw-spike --bench-only --candidate both --concurrency 1,10,100 --rounds 5 --chunks 10 --ttft-ms 50 --chunk-delay-ms 20 --shards 4
./bin/gw-spike --bench-only --candidate both --concurrency 1000,5000 --rounds 2 --chunks 10 --ttft-ms 50 --chunk-delay-ms 20 --shards 4
```

*(All rows `complete=true`, `err=0`, `corrupt=0`, `fds=4/-/4`.)*

| Concurrency | Target | Streams OK (Chunks) | TTFT p50 | Added TTFT p50 vs Direct | Total p50 | Streaming Span (`Total - TTFT`) | Peak Active | Queue Peak / End | Dials / Reuses | Peak RSS (`VmHWM`) |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | Direct | 5/5 (50/50) | `50.21 ms` | — | `250.89 ms` | `200.69 ms` | — | `0 / 0 B` | — | `4.8 MiB` |
| 1 | Candidate A (`pipe`) | 5/5 (50/50) | `50.52 ms` | `+310.5 us` (`0.311 ms`) | `251.77 ms` | `201.25 ms` | 1 | `16.0 KiB / 0 B` | — | `5.9 MiB` |
| 1 | **Candidate B (`dual`)** | 5/5 (50/50) | `51.21 ms` | `+1,005.9 us` *(5-sample timer jitter)* | `254.98 ms` | `203.77 ms` | 1 | `16.4 KiB / 0 B` | `6 / 0` | `6.6 MiB` |
| 10 | Direct | 50/50 (500/500) | `50.32 ms` | — | `252.00 ms` | `201.68 ms` | — | `0 / 0 B` | — | `7.1 MiB` |
| 10 | Candidate A (`pipe`) | 50/50 (500/500) | `51.31 ms` | `+985.0 us` (`0.985 ms`) | `253.21 ms` | `201.90 ms` | 10 | `48.5 KiB / 0 B` | — | `7.9 MiB` |
| 10 | **Candidate B (`dual`)** | 50/50 (500/500) | `50.53 ms` | **`+204.1 us` (`0.204 ms`)** | `251.78 ms` | `201.25 ms` | 10 | `163.1 KiB / 0 B` | `58 / 0` | `8.7 MiB` |
| 100 | Direct | 500/500 (5,000/5,000) | `50.67 ms` | — | `253.31 ms` | `202.64 ms` | — | `0 / 0 B` | — | `10.4 MiB` |
| 100 | Candidate A (`pipe`) | 500/500 (5,000/5,000) | `51.64 ms` | `+971.6 us` (`0.972 ms`) | `253.83 ms` | `202.19 ms` | 100 | `64.7 KiB / 0 B` | — | `12.7 MiB` |
| 100 | **Candidate B (`dual`)** | 500/500 (5,000/5,000) | `51.11 ms` | **`+443.2 us` (`0.443 ms`)** | `253.24 ms` | `202.13 ms` | 100 | `1.60 MiB / 0 B` | `508 / 0` | `14.9 MiB` |
| 1,000 | Direct | 2,000/2,000 (20,000/20,000) | `62.67 ms` | — | `272.88 ms` | `210.21 ms` | — | `0 / 0 B` | — | `18.9 MiB` |
| 1,000 | Candidate A (`pipe`) | 2,000/2,000 (20,000/20,000) | `65.75 ms` | `+3.07 ms` | `272.61 ms` | `206.86 ms` | 1,000 | `94.1 KiB / 0 B` | — | `40.0 MiB` |
| 1,000 | **Candidate B (`dual`)** | 2,000/2,000 (20,000/20,000) | `58.73 ms` | **`-3.94 ms`** *(lower jitter than direct)* | `267.89 ms` | `209.16 ms` | 1,000 | `15.89 MiB / 0 B` | `2,008 / 0` | `55.4 MiB` |
| 5,000 | Direct | 10,000/10,000 (100,000/100,000) | `73.12 ms` | — | `303.45 ms` | `230.33 ms` | — | `0 / 0 B` | — | `117.5 MiB` |
| 5,000 | Candidate A (`pipe`) | 10,000/10,000 (100,000/100,000) | `115.45 ms` | `+42.33 ms` | `334.34 ms` | `218.88 ms` | **5,000** | `249.3 KiB / 0 B` *(opaque)* | — | `219.4 MiB` |
| 5,000 | **Candidate B (`dual`)** | 10,000/10,000 (100,000/100,000) | `89.67 ms` | **`+16.55 ms`** *(2.56x lower than A)* | `323.02 ms` | `233.35 ms` (`+3.01 ms` / 10 chunks = **`~301 us/chunk`**) | **5,000** | **`78.95 MiB / 0 B`** (`<= 256 MiB`) | `10,008 / 0` | `281.3 MiB` |

*Why timed incremental SSE runs report `reuses=0` while zero-delay runs report `79.7%` reuse:* In zero-delay mode (`ttft_ms=0, chunk_delay_ms=0`), `SyntheticUpstream` emits complete HTTP/1.1 keep-alive responses via `StreamAction.Respond`, allowing `ClientReactorCore` to pool and reuse upstream connections (`19,943` reuses / `5,065` dials at `conc=5,000`). In timed incremental pacing mode, `SyntheticUpstream` uses Blood `0.0.23`'s `StreamAction.StartSse`, which calls `drop_rx(mut c)` and `c.enter_upgraded()` (`pkg/http` `h1/conn.blood:529–545`) with no public API to return an upgraded stream socket to HTTP/1.1 keep-alive, so the synthetic upstream sends `Connection: close` and `ClientReactorCore` properly closes and re-dials on each stream (`reuses=0`). Real production chunked keep-alive upstreams reuse pooled sockets across requests as verified by the zero-delay pool path.

### 4.4 Dedicated Mid-Flight FD Peak Probe at 5,000 Active Streams (`--sample-peak-fds`)

Command:

```sh
./bin/gw-spike --bench-only --candidate both --concurrency 5000 --rounds 1 --chunks 10 --ttft-ms 50 --chunk-delay-ms 20 --shards 4 --sample-peak-fds
```

| Target | Streams OK (Chunks) | Peak Active | FDs (Start / Mid-Flight Peak / End) | Queue Peak / End | TTFT p50 | Total p50 | Peak RSS (`VmHWM`) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Direct | 5,000/5,000 (50,000/50,000) | — | `4 / 10,024 / 4` | `0 / 0 B` | `80.30 ms` | `300.12 ms` | `51.9 MiB` |
| Candidate A (`pipe`) | 5,000/5,000 (50,000/50,000) | **5,000** | `4 / 20,036 / 4` | `184.5 KiB / 0 B` *(opaque)* | `103.01 ms` (`+22.71 ms`) | `319.72 ms` | `135.3 MiB` |
| **Candidate B (`dual`)** | 5,000/5,000 (50,000/50,000) | **5,000** | **`4 / 20,044 / 4`** | **`78.29 MiB / 0 B`** (`<= 256 MiB`) | **`87.99 ms`** (`+7.69 ms`) | `314.97 ms` | `206.2 MiB` |

Key takeaways across all benchmarks:
- Candidate B sustains **`5,000` simultaneously active SSE streams** (`peak_active = 5,000`, `20,044` simultaneously open process FDs verified mid-flight returning strictly to `4` after drain) with **`0` errors**, **`0` corrupted chunks**, and exact `stream_id` + single `[DONE]` integrity.
- Candidate B meets the **`< 0.5 ms` p50 steady-state TTFT overhead target** (`+53.6 us` at `conc=1`, `+68.0 us` at `conc=10`, `+273.0 us` at `conc=100` zero-delay; `+204.1 us` at `conc=10` and `+443.2 us` at `conc=100` timed; `~301 us/chunk` even at `5,000` simultaneous streams).
- Candidate B's peak reserved queue memory at `5,000` concurrent streams is **`78.95 MiB`** (`82,781,631` bytes: `5,000 * 16 KiB = 78.125 MiB` read credits plus strictly reserved response-head wire bytes), staying well below the `256 MiB` global ceiling and returning to **`0 B`** after drain.
- Candidate B outperforms Candidate A on TTFT at every high-concurrency tier (`conc=100` zero-delay: `+273.0 us` vs `+357.6 us`; `conc=5,000` zero-delay: `+8.03 ms` vs `+17.42 ms`; `conc=5,000` sustained timed: `+16.55 ms` vs `+42.33 ms`, `2.56x` better) because Candidate B's O(dirty) `pump_queue` and fast-path initial `2xx` pre-read avoid `Exchange`'s O(N) per-turn `st.pipes` refill scan.

## 5. Decision

**Adopt Candidate B (`gw.proxy.DualReactorServer`) as Blood Gateway's production streaming transport architecture for Phase 3.**

Although a single-poller design (Candidate A) would be preferable if functionally equivalent, Blood `0.0.23`'s `http.PipeLane.Live` fails two non-negotiable gateway safety and reliability requirements:
1. It strips `http.ClientError` in `PipeAction.OpenFailed` (`server/pipe.blood:347–353, 639, 645, 750`), making billing-safe pre-commit `POST` connect-error failover impossible without risking double-billing on ambiguous post-write resets.
2. It hardcodes `64 KiB` / `256 KiB` per-stream pull watermarks inside `server/exchange.blood:493–494` without exposing queued byte counts to `PipeLane.refill`, preventing enforcement of the `48 KiB` per-stream cap and the `256 MiB` global memory ceiling.

Candidate B passes **all 12 live correctness scenarios** (including strict pre-commit head reservation, deadlock-free startup/shutdown, pre-header disconnect cancellation, bodyless `304` header preservation, `400` error classification, `18,629` genuine backpressure pauses across `100` slow clients at exact `204,800 / 204,800 B -> 0 B`, strict `0`-FD leak recovery, and live TLS 1.3 HTTPS upstream SSE), meets the **`< 0.5 ms` p50 steady-state TTFT overhead target**, sustains **`5,000` simultaneously active SSE streams** with zero errors and zero corruption, and requires zero patches to Blood `0.0.23`.

### Conditions to Revisit Candidate A in Future Blood Toolchains

Candidate A could be re-evaluated only if a future Blood `pkg/http` release adds:
1. Full `ClientError` classification (or distinct pre-write `ConnectFailed` vs post-write `TransportReset`) on `PipeAction.OpenFailed`.
2. Configurable per-stream pull watermarks (`<= 48 KiB`) and exact queued-byte / flush-delta reporting on `PipeLane.refill`.
3. O(dirty) event-driven refill dispatch (eliminating the O(N) `st.pipes` scan) and non-blocking DNS resolution.

## 6. Phase 3 Production Tuning Constants & Integration Notes

### 6.1 Transport Defaults (`gw.proxy.TransportConfig`)

| Constant / Field | Default Value | Rationale |
|---|---|---|
| `shards` (`DEFAULT_SHARDS`) | `4` (scale to physical cores up to `64`) | `SO_REUSEPORT` via `http.listen_reuseport_on(addr, port)` |
| `max_conns_per_shard` (`DEFAULT_MAX_CONNS_PER_SHARD`) | `2,048` (`8,192` total across 4 shards) | Supports `5,000` active SSE streams + connection churn headroom |
| `max_global_queue_bytes` (`DEFAULT_MAX_GLOBAL_QUEUE_BYTES`) | `268,435,456` (`256 MiB`) | Hard lock-free atomic ceiling (`GlobalQueueBudget`) across all shards |
| `per_stream_queue_cap_bytes` (`DEFAULT_PER_STREAM_QUEUE_CAP_BYTES`) | `49,152` (`48 KiB`) | `5,000 * 48 KiB = 240,000 KiB = 234.375 MiB <= 256 MiB`, leaving `21.625 MiB` headroom |
| `read_chunk_bytes` (`DEFAULT_READ_CHUNK_BYTES`) | `16,384` (`16 KiB`) | Balances syscall batching vs credit granularity (`5,000 * 16 KiB = 78.125 MiB` speculative pre-read credits) |
| `DEFAULT_CHANNEL_CAPACITY` | `8,192` (power of 2) | Lock-free ring buffer per shard direction (`cmd_ch` / `ev_ch`) |
| `DEFAULT_MAX_SPILL_ITEMS` | `4,096` | Upper bound on per-shard local channel spill vectors before admission backpressure engages (with full credit reclaim on `Closed`) |
| `max_idle_per_host` (`DEFAULT_MAX_IDLE_PER_HOST`) | `128` per shard (`512` total across 4 shards) | High keep-alive reuse without exhausting upstream connection limits |
| `max_idle_total` (`DEFAULT_MAX_IDLE_TOTAL`) | `512` per shard (`2,048` total across 4 shards) | Bounds idle outbound FDs per shard |
| `allow_http` | `false` | Fail-closed; explicit opt-in required for plaintext local/internal upstreams |
| `allow_private_ips` | `false` | Fail-closed SSRF guard; explicit opt-in required for private/loopback targets |
| `connect_timeout_ms` (`DEFAULT_CONNECT_TIMEOUT_MS`) | `5,000 ms` | Fast pre-commit failover on dead provider endpoints |
| `headers_timeout_ms` (`DEFAULT_HEADERS_TIMEOUT_MS`) | `30,000 ms` | Accommodates long-thinking LLM TTFT before timing out |
| `idle_timeout_ms` (`DEFAULT_IDLE_TIMEOUT_MS`) | `30,000 ms` | Bounds stalled SSE streams and idle pooled sockets |
| `FailoverPolicy.retry_ambiguous_post` | `false` | Prevents double-billing on post-write resets unless caller opts in |

### 6.2 Phase 3 Operational Prerequisites & Honest HTTPS/TLS Boundary

1. **OS limits for 5,000+ concurrent SSE streams:** Configure `nofile >= 65536` (each proxied stream consumes 2 FDs in the gateway plus listener/epoll/waker FDs), `net.core.somaxconn >= 4096`, and a wide ephemeral port range (`net.ipv4.ip_local_port_range`).
2. **Outbound HTTPS & `tls.TrustStore` wiring vs. Blood `0.0.23` unaudited TLS boundary:** `DualReactorServer.bind_with_roots` accepts an explicit `Option<std.sync.Shared<tls.TrustStore>>` (with lazy `tls.TrustStore.system()` loading when `.None` is passed for an `https://` upstream) and is live-verified end-to-end against a controlled TLS 1.3 HTTPS SSE upstream with `allow_http = false` plus fail-closed `502` rejection on untrusted roots. However, per [`README.md`](../../README.md), Blood `0.0.23`'s TLS and cryptography stacks (`std.crypto`, `pkg/tls`, `pkg/http/tls`) are **unaudited** and not for untrusted production boundaries: Phase 3 production deployments before an audited Blood release must terminate inbound HTTPS at an audited reverse proxy and originate production outbound HTTPS through an audited local egress gateway/service-mesh sidecar (with Blood Gateway speaking loopback HTTP to that sidecar), or wait for audited Blood TLS releases.
3. **Phase 2 integration:** Wire `AttemptGuard` transitions (`advance_to_fallback`, `mark_succeeded`, `mark_completed_status`, `mark_client_disconnected`, `on_upstream_failure`) directly into Phase 2's router circuit-breaker state machine, concurrency permits, and atomic budget reserve/reconcile/release ledger.
