# ADR 0001: Live HTTP/SSE Streaming Proxy Transport Architecture

- **Status:** Accepted
- **Date:** 2026-12-27
- **Packages:** `gw.proxy` (`pkg/proxy/src/*`), `gw.spike` (`bench/proxy_spike/src/*`)
- **Blood Toolchain:** `0.0.23` (`pkg/http` and `pkg/tls` audited from locked workspace packages)

## 1. Context & Architectural Requirements

Before implementing Phase 3 (Live Streaming Proxy Engine), Blood Gateway requires experimentally verified evidence for how the transport layer achieves all six production requirements simultaneously on Linux ARM64/x86_64 and macOS:

1. **Low latency overhead:** `< 0.5 ms` (`500 us`) p50 added TTFT overhead target in steady-state proxying, measured exclusively with monotonic `std.perf.now_ns()` (never `http.RequestMeta.start_ns`, which carries millisecond granularity), clearly distinguishing per-chunk steady-state streaming overhead from end-to-end TTFT and requiring an uncontended dedicated benchmark run in Phase 7 for final `< 0.5 ms` p50 TTFT sign-off (see §4.3).
2. **High concurrent SSE fan-out with strict integrity:** `5,000` simultaneously active SSE streams with `0` errors, `0` corrupted or dropped chunks, exact per-chunk `stream=<id>` stream-identity verification, exact single terminal `data: [DONE]` framing strictly after all sequence chunks, exact sample completeness (`total_streams == concurrency * rounds` and `total_chunks == expected_chunks`), and strict `0`-FD recovery (`fds_after <= fds_before`, reading `/proc/self/fd` on Linux with `/dev/fd` fallback on macOS and failing closed on read error).
3. **Strict bounded global streaming memory (all response & error classes):** Hard `256 MiB` (`268,435,456` bytes) aggregate downstream queue memory ceiling across all shards and streams (`48 KiB` = `49,152` bytes per-stream cap so `5,000 * 48 KiB = 240,000 KiB = 234.375 MiB <= 256 MiB`, leaving `21.625 MiB` headroom).
   - **Head-before-body reservation:** Reserve and commit the filtered response head (`estimate_sse_head_wire_bytes` + `StreamQueueLease.reserve_exact_tx`) *before* requesting upstream body read credits (eliminating any `head_bytes + pre_read > per_stream_cap` deadlock on valid large headers).
   - **Bodyless, `HEAD`, admission-503, and error reply accounting:** Compute exact serialized HTTP/1.1 wire bytes (`estimate_reply_wire_bytes_for`) and charge ALL bodyless upstream responses (`204`, `304`, `205`, `HEAD` preserving upstream representation `Content-Length` via `http.Body.SizedEmpty` with `0` wire body bytes), admission/empty-route/overload `503` replies (routed through `inbound_finish_with_reply` in `DualBridgeWorkerLane.try_submit`, never returning unbudgeted `http.Overloaded`), and generated `502`/`503` error replies against BOTH `per_stream_queue_cap_bytes` and `GlobalQueueBudget` *before* enqueueing downstream, retaining the reservation until downstream socket flush completes (`Connection: close` via `DualBridgeExchange.on_send` -> `PushPull(finish: .Close)` -> `Exchange.on_close`), falling back to bounded `502`/`503` or `Outcome.Abort` (`0` wire bytes) under sub-header budgets.
   - **Parser/transport error socket boundary (`BudgetedInboundNet`):** Wrap the inbound `http.Reactor`'s `std.sys.Net` service with `BudgetedInboundNet`, intercepting every untracked write synthesized directly by `http.Reactor` (parser `400 Bad Request`, `408`, `413`, `414`, `431`, `501`, `OPTIONS *`, `100 Continue`, or unmatched routes) to reserve its exact serialized wire bytes against `per_stream_queue_cap_bytes` and `GlobalQueueBudget` *before* `send_from` writes a single byte — failing the write with `ECONNRESET` and closing the socket with `0` unbudgeted bytes on the wire when the ceiling cannot cover it.
   - **Active backpressure & zero leaks:** Maintain `actual_queued + outstanding_credits <= budget.used() <= budget.limit()` at every step, engage genuine pause -> drain -> resume under slow downstream socket occupancy, and leak `0` bytes across normal close, upstream error, pre-header/mid-stream client disconnect, parser refusal, or mid-flight shutdown.
4. **Billing-safe pre-commit failover (including TLS 1.3 ambiguity):** Wired directly to `gw.core.CommitState` (`PreCommit`, `HeadersCommitted`, `BodyCommitted`) and `gw.core.AttemptRecord.can_retry()`:
   - Suppress upstream retryable `429`, `503`, and strictly pre-write `ConnectError`/`DnsError`/`ConnectTimeout` failures while `PreCommit`, cancel/close attempt 1, dispatch attempt 2 to the fallback deployment, and emit **one** clean downstream SSE response.
   - **Never** retry after `HeadersCommitted` or `BodyCommitted`; abort the downstream stream cleanly.
   - Classify post-write transport resets, header timeouts, **and `RequestError.Tls`** on non-idempotent requests (`POST`/`PATCH`) as `ambiguous_billing = true` — because Blood `0.0.23` also emits `RequestError.Tls` when an established TLS 1.3 peer truncates/closes *after* reading a `POST` body — blocking automatic fallback under the default policy (`retry_ambiguous_post = false`) and returning `502` with `X-Blood-Gateway-Billing-Status: ambiguous` and `X-Gateway-Ambiguous-Billing: true` (while still permitting retries on safe idempotent `GET`/`HEAD` or explicit `retry_ambiguous_post = true`).
   - Preserve filtered upstream headers (`ETag`, `Content-Type`, `Cache-Control`) on bodyless `204`/`304`/`HEAD` responses, preserve validated upstream `HEAD` `Content-Length` via `http.Body.SizedEmpty(len)` (or `http.Body.Empty` when absent, never synthesizing `"OK\n"`), and classify completed upstream `4xx`/`5xx` responses with bodies as `ProviderError` / `failed_streams`.
5. **Non-loopback host binding, all-shard startup barrier, immediate runtime failure propagation, and out-of-band cancellation:**
   - Bind listeners with `http.listen_reuseport_on(addr, port)` rather than loopback-only `http.listen_reuseport`.
   - Coordinate startup readiness across ALL `N` shards before marking `Handle` ready: each shard reports `Ok(())`/`Err(IoError)` only after BOTH inbound `http.Reactor` and outbound `http.ClientReactorCore` initialize and exchange wakers; if ANY shard fails initialization, `Handle.shutdown()` immediately stops and wakes all sibling shards, joins every shard task cleanly, returns `false` from `Handle.wait_ready`, and propagates `Err` with `0` leaked listeners or FDs.
   - **Immediate runtime shard-failure propagation:** Every shard task wrapper in both `DualReactorServer` and `PipeServer` catches any runtime error or unexpected early/abnormal exit while `!handle.is_stopping()`, records the first fatal error in a shared slot, immediately calls `handle.shutdown()` to stop and wake all sibling shards without waiting for an external shutdown signal, and propagates every abnormal `Task.join` error.
   - **Out-of-band cancellation independent of command spill:** Every open attempt retains a shared per-attempt atomic `CancelToken` across `Opening`, `WaitingHead`, and `Streaming`/`BodyIdle` in BOTH inbound and outbound tables; cancelling an attempt ALWAYS flips its `CancelToken`, arms a shard-level `cancel_sweep_needed` atomic, and unconditionally wakes `out_waker.wake()` — guaranteeing prompt upstream cancellation and `BodyIdle` teardown even when `cmd_ch` AND all `DEFAULT_MAX_SPILL_ITEMS = 4,096` local command spill slots are 100% saturated with non-`Read` commands. Shutdown likewise uses shared `Atomic<bool>` stop flags plus unconditional `waker.wake()`.
6. **Fail-closed security & honest TLS boundary:** `allow_http = false` and `allow_private_ips = false` by default in `gw.proxy.TransportConfig` (named `TransportConfig` under `namespace gw.proxy` to satisfy Blood `0.0.23` lexicon lint rule `lex_stutter_type`), with explicit `Option<std.sync.Shared<tls.TrustStore>>` wiring for outbound `https://` upstreams while honoring Blood `0.0.23`'s unaudited TLS security boundary documented in [`README.md`](../../README.md).

## 2. Blood `0.0.23` `pkg/http` Candidates Evaluated

We implemented both transport architectures in `pkg/proxy/src/` behind the shared contracts in [`transport.blood`](../../pkg/proxy/src/transport.blood) (`TransportConfig`, lock-free `GlobalQueueBudget`, `StreamQueueLease`, `FailoverPolicy`, `AttemptGuard`, `RouteTable`, `Metrics`) and evaluated both against the exact same controlled local synthetic HTTP/SSE upstream and async load harness in [`bench/proxy_spike/src/`](../../bench/proxy_spike/src/).

### Candidate A: Shared-Poller `http.PipeLane` Wrapper ([`pipe_wrapper.blood`](../../pkg/proxy/src/pipe_wrapper.blood))

- Uses `http.BoundServer` (`SO_REUSEPORT` shards) + `http.Exchange` returning `http.Outcome.Pipe`.
- Wraps Blood `0.0.23`'s `http.PipeLane.Live` in a custom `FailoverPipeLane` layer that intercepts `OpenedHead`, `OpenFailed`, `Chunk`, `Abort`, and `refill` on the shared ingress `std.sys.Poller`.
- **Theoretical appeal:** Single poller and single thread per shard (zero cross-thread channel hops).

### Candidate B: Sharded Dual-Reactor ([`dual_reactor.blood`](../../pkg/proxy/src/dual_reactor.blood))

- Each `SO_REUSEPORT` shard (bound via `http.listen_reuseport_on(addr, port)`) runs two cooperating non-blocking reactors bridged by lock-free bounded `std.sync.Channel` queues (`DEFAULT_CHANNEL_CAPACITY = 8,192`, `try_send` handling `Full`/`Closed`, hard local spill cap `DEFAULT_MAX_SPILL_ITEMS = 4,096` on both directions) and coalesced explicit `std.sys.Waker` notifications:
  - **Inbound task:** `http.Reactor` + `http.Exchange` configured with `BodyPlan.Worker { max_bytes: .None }`, a zero-thread `DualBridgeWorkerLane` (`max_response_bytes = per_stream_queue_cap_bytes`, routing ALL admission/empty-route/overload `503`s through `inbound_finish_with_reply` rather than returning unbudgeted `http.Overloaded`), and `BudgetedInboundNet` wrapping `std.sys.Net` so parser-generated `400`/`408`/`413`/`414`/`431`/`501`/`OPTIONS *`/`100 Continue` responses are also strictly budgeted before `send_from`. Holding the stream in `PreCommit` defers emitting HTTP response headers until the outbound reactor reports upstream status and `StreamQueueLease.reserve_exact_tx` reserves the full response head wire bytes (`WaitingHeadBudget -> ApplyingHead -> Streaming` for bodies, `WaitingReplyBudget -> ApplyingReply -> FlushingReply` for bodyless/error replies). On body commit, emits `Outcome.Sse { head, config: SseConfig { max_queue_bytes: per_stream_queue_cap_bytes } }` and pushes chunks via `Reactor.push_sse_raw_sockets` using an O(dirty) `pump_queue` (avoiding per-tick O(N) scans across idle streams), requesting upstream body reads ONLY *after* response headers are reserved and committed.
  - **Outbound task:** Dedicated `http.ClientReactorCore` with keep-alive pooling, dense generation-checked `OutboundTable` holding linear `http.BodyHandle` ownership, per-attempt atomic `CancelToken` across BOTH `Opening` and `Streaming`/`BodyIdle` swept via `cancel_sweep_needed` independent of command spill capacity, `(conn_id, attempt_seq) -> slot` lookup for immediate pre-header cancellation (`OutboundCmd.CancelAttempt`), upstream `HEAD` `Content-Length` extraction before hop-by-hop header stripping (`parse_valid_content_length` -> `http.Body.SizedEmpty`), explicit `Option<std.sync.Shared<tls.TrustStore>>` roots (`DualReactorServer.bind_with_roots` with lazy `tls.TrustStore.system()` fallback), preservation of unrelated reactor completions on synchronous `ticket.gen == 0` open failures, hard-capped completion spill with `spill_aborts` notification on overflow, and exhaustive `http.ClientError` inspection.
- **Exact memory accounting & zero-leak teardown:** Every SSE response head, bodyless/`HEAD`/admission/error reply (`estimate_reply_wire_bytes_for`), parser/transport refusal (`BudgetedInboundNet`), and upstream `submit_read` reserves exact bytes against `GlobalQueueBudget` before writing to a client socket, reconciles strictly against `Reactor.stream_queued(conn)` (`reconcile_downstream_queued`, also updating the atomic `Metrics.downstream_queued_bytes` / `peak_downstream_queued_bytes` gauge), and releases every reserved byte on flush, EOF, abort, `Exchange.on_close`, socket close, or spill/teardown drain.

## 3. Reproducible Blockers Found in Blood `0.0.23` `http.PipeLane.Live` (Candidate A)

Auditing the locked Blood `0.0.23` `pkg/http` source revealed three concrete architectural blockers in `http.PipeLane.Live` that cannot be solved from an external `PipeLane` wrapper:

1. **Blocker 1 — `PipeAction.OpenFailed` discards `http.ClientError` (connect failure vs. ambiguous POST blindness):**
   - In `pkg/http` `server/pipe.blood` (`pipe_error_status` lines `347–353`; `PipeAction.OpenFailed` emissions at lines `639`, `645`, and `750`), `PipeLane.Live` collapses every `http.ClientError` into a bare `status: u16` (`502` or `504`) and wipes the error before emitting `PipeAction.OpenFailed { conn, meta, status, head_only }`.
   - `RequestError.Connect` (safe pre-write connection refusal -> `502`) is indistinguishable from `RequestError.Transport` / `RequestError.Tls` (ambiguous post-write close/truncation after request body transmission -> `502`), and `TimeoutPhase.Connect` (`504`) is indistinguishable from `TimeoutPhase.Header` (`504`).
   - Consequently, a billing-safe `PipeLane` wrapper **must** treat all `POST` `OpenFailed` events as `AmbiguousBilling`, which breaks legitimate pre-commit failover on unreachable primary deployments (`pre_commit_connect_post = false` in live verification below).

2. **Blocker 2 — Hardcoded downstream pull queue limits and opaque `refill` accounting:**
   - In `pkg/http` `server/exchange.blood` (lines `493–494`, `1727–1752`), `Exchange` hardcodes `EXCHANGE_PULL_HIGH_WATER = 65_536` (`64 KiB`) and `EXCHANGE_PULL_MAX_QUEUE_BYTES = 262_144` (`256 KiB`) as `priv const`s, and passes only boolean `ready_conns: [ConnId]` (`stream_queued < 65_536`) to `PipeLane.refill` without exposing actual per-connection queued bytes or flush deltas.
   - At `5,000` slow streams, `Exchange` can buffer `5,000 * 64 KiB = 320,000 KiB = 312.5 MiB` (and up to `5,000 * 256 KiB = 1,280,000 KiB = 1.221 GiB` under the `256 KiB` per-stream hard cap) inside downstream socket buffers before `refill` pauses, exceeding the `256 MiB` global ceiling while remaining invisible to external wrappers.
   - Furthermore, `server/exchange.blood` lines `1727–1740` perform an O(N) scan over all active `st.pipes.values_view_mut()` on every reactor turn and pass every eligible `ConnId` to `PipeLane.refill` even when a read is already in flight.

3. **Blocker 3 — Synchronous `resolve_request` / `HostLookup`, per-op `Mutex<Option<PipeInner>>` swaps, and no `io_uring`:**
   - `PipeLane.Live` calls `client_cfg.resolve_request` (which invokes `HostLookup`) synchronously inside `pipe_op_step` on the ingress reactor thread (`server/pipe.blood:624`), swaps `Mutex<Option<PipeInner>>` across `step`/`refill`/`next_deadline_ns`, disables Linux `io_uring` when `PipeLane.is_active()` (`server/server.blood:742`), and sets `read_in_flight = false` on `Opened` (`server/pipe.blood:667`) until a subsequent `refill` pass.

## 4. Experimental Evidence

All workspace unit/integration tests (`97/97` passed across the workspace; `27/27` in `gw.proxy` and `gw.spike`, `0` lint findings) and live benchmarks were executed inside the locked Blood `0.0.23` Linux ARM64 container (`--ulimit nofile=65536:65536`, zero paid APIs, local controlled synthetic HTTP/SSE and TLS 1.3 upstreams). Every SSE stream validates `stream=<id>` ownership on every chunk, sequential `0..N-1` numbering, per-chunk FNV-1a payload checksums, and exactly one terminal `data: [DONE]` frame strictly after the final data chunk; benchmark and correctness runs propagate all worker, proxy, and upstream shard task errors and fail non-zero if `complete != true`.

### 4.1 Live 15-Point Correctness Matrix

Command (`shards=4` for the multi-shard proxy correctness harness and `shards=1` for isolated single-fixture TLS/large-header/bodyless/pre-header-cancel probes; `--sample-peak-fds` toggles mid-flight FD sampling identically across correctness and benchmark runs):

```sh
./bin/gw-spike --verify-only --candidate both --shards 4 --slow-clients 100 --sample-peak-fds
```

| # | Correctness Scenario | Candidate A (`pipe`) | Candidate B (`dual`) | Notes |
|---|---|---|---|---|
| 1 | Pre-commit `429` failover -> single clean `200` SSE from fallback | PASS (`true`) | PASS (`true`) | Verified fallback tag, `stream_id`, FNV-1a checksums, single `[DONE]` |
| 2 | Pre-commit `503` failover -> single clean `200` SSE from fallback | PASS (`true`) | PASS (`true`) | Verified fallback tag, `stream_id`, FNV-1a checksums, single `[DONE]` |
| 3 | Pre-commit `POST` connect-refused failover | **FAIL (`false`)** | **PASS (`true`)** | Reproduces Candidate A Blocker 1 (`PipeAction.OpenFailed` hides `RequestError.Connect`) |
| 4 | Post-commit upstream failure -> zero fallback retries | PASS (`true`) | PASS (`true`) | `fallback.healthy_requests` unchanged; `post_commit_aborts` incremented |
| 5 | Ambiguous HTTP `POST` reset (body read, 0 response bytes) blocked by default | PASS (`true`) | PASS (`true`) | `502`, `0` retries; Candidate B emits `X-Blood-Gateway-Billing-Status: ambiguous` & `X-Gateway-Ambiguous-Billing: true` |
| 6 | Ambiguous HTTP `POST` opt-in retry (`retry_ambiguous_post = true`) | PASS (`true`) | PASS (`true`) | Retries fallback cleanly when explicitly enabled |
| 7 | Bodyless `304` header preservation (`ETag`) & `400` error-body classification | PASS (`true`) | PASS (`true`) | Filtered headers preserved on `304`; completed `400` body recorded as `ProviderError` / `failed_streams` |
| 8 | **TLS 1.3 post-write `POST` truncation ambiguity** (`pri=1 POST, fb=0 POST`) | — *(dual-only)* | **PASS (`true`)** | Primary TLS 1.3 reads POST body & aborts before headers; default policy returns `502` + `X-Blood-Gateway-Billing-Status: ambiguous` (`fb_posts == 0`), while safe `GET` retries fallback (`fb_gets == 1`) |
| 9 | **Large 36 KiB response headers + 27,000 B body against 48 KiB cap (HTTP & TLS 1.3)** | — *(dual-only)* | **PASS (`true`)** | 3 concurrent requests under 96 KiB global budget complete `200 OK` with intact 27,000 B body & `budget.end() == 0` (proves head-before-body eliminates large-header deadlock) |
| 10 | **Bodyless (`204`, `304`, `HEAD 200`) & error reply `GlobalQueueBudget` ceiling** | — *(dual-only)* | **PASS (`true`)** | At `1,024 B` cap, 37.5 KiB `204`/`304`/`HEAD 200` rejected with bounded `502`/`503` (`0 < peak <= 1,024 B`, `end == 0`); at extreme `128 B` cap, aborts with `0` wire bytes (`peak == 0`) |
| 11 | Slow downstream clients (`100` uncapped clients + 2 stalled `6.4 MiB` streams under `200 KiB` global cap, `32 KiB` per-stream) | Partial (`pauses=0`, opaque downstream queue, tracked `74,155 B` in-flight only) | **PASS (`true`, `pauses=17,324`, `sock_q_peak=65,536 B`, `peak=204,800/204,800 B`, `end=0 B`)** | Proves BOTH genuine backpressure pause -> drain -> resume AND real sustained downstream socket `tx` queue occupancy (`64 KiB = 2 * 32 KiB`) with `0` underflows |
| 12 | Mid-stream client disconnect cancels upstream promptly | PASS (`true`) | PASS (`true`) | `active_streams == 0`, upstream cancelled, `queue_end == 0 B` |
| 13 | Pre-header client disconnect cancels opening upstream during slow TTFT | PASS (`true`) | **PASS (`true`)** | `OutboundCmd.CancelAttempt` + per-open atomic `cancelled` flag closes slow-head upstreams well under `1.5 s` (`headers_timeout = 10 s`) with `0` leaked slots/bytes |
| 14 | Strict FD recovery (`/proc/self/fd` on Linux, `/dev/fd` fallback on macOS, fails closed, `after <= before`) | PASS (`4 -> 448 -> 4`) | PASS (`4 -> 383 -> 4`; `4 -> - -> 4` without `--sample-peak-fds`) | Exact baseline restoration (`+0` leaked FDs); unit tests also prove 0-FD teardown on partial multi-shard init failure |
| 15 | Outbound HTTPS/TLS origination & fail-closed rejection | Smoke (`true`: policy + client-reactor TLS error) | **Live TLS 1.3 HTTPS SSE (`true`: custom `TrustStore`, `allow_http=false` + untrusted `502` reject)** | Proves `DualReactorServer.bind_with_roots` end-to-end TLS 1.3 origination; subject to Blood `0.0.23` unaudited TLS note (§6.2) |

**Additional unit & raw-wire regression tests in `gw.proxy` (`transport_tests.blood`):**
- Strict multi-task `GlobalQueueBudget` contention invariant (`actual_queued + outstanding_credits <= limit`).
- **Admission `503` & parser `400` raw-wire budget tests** at `64 B`, `128 B`, and `1,024 B` caps (plus `950 B` pre-held contention): proves `0` unbudgeted wire bytes are written when the cap is exceeded and `total_reserved_bytes == raw_wire_bytes.len()` exact byte matching when permitted.
- **Out-of-band `BodyIdle` cancellation under 100% saturated `4,096`-slot non-`Read` command spill:** proves `CancelToken` + `cancel_sweep_needed` + unconditional `out_waker.wake()` closes an active `BodyIdle` upstream TCP connection promptly even when all `4,096` spill slots contain non-evictable teardown commands.
- **Immediate runtime shard-failure propagation (4-shard `DualReactorServer` and 4-shard `PipeServer`):** injecting a `BrokenPipe` on shard 4 at `150 ms` after readiness flips `handle.is_stopping() == true` promptly without external shutdown, tears down all sibling shards with `0` leaked FDs, and propagates `Err(BrokenPipe)`.
- **Raw-wire `HEAD 200` `Content-Length` preservation (`Body.SizedEmpty`) & exact literal-`.len()` 1-byte wire parity:** All response status-line and header wire-size calculations in `estimate_reply_wire_bytes_for` and `estimate_sse_head_wire_bytes` derive directly from exact string-literal `.len()` constants (zero hand-counted magic integers, including the `41`-byte `"Content-Type: text/plain; charset=utf-8\r\n"` default). Verifies upstream `HEAD 200` with `Content-Length: 999`, `Content-Type: application/json`, and `ETag` emits exact `Content-Length: 999` (never `3`), preserved `Content-Type` and `ETag`, `0` wire body bytes, and exact `GlobalQueueBudget` byte matching (and `Content-Length: 0` when upstream omits `Content-Length`), plus exact-cap vs 1-byte-short rejection across `HEAD 200` missing `Content-Type` (`137 B` exact / `136 B` -> bounded `130 B` `502` / `129 B` -> `0 B` abort), the `154 B` internal-error mismatch branch (`154 B` / `153 B` -> bounded `142 B` `502` / `141 B` -> `0 B` abort), and synthesized `204`/`304`/`205`/`502`/`503`/`400`/`501` paths.
- Saturated `cmd_ch` shutdown via atomic stop flag + direct `waker.wake()`, startup handshake error unblock, hard `DEFAULT_MAX_SPILL_ITEMS` (`4,096`) spill cap on both directions with credit reclamation, cancelled already-channelled `OutboundCmd.Open` skip (0 accepted TCP sockets), and 2-shard partial initialization failure teardown with `0` leaked FDs.

### 4.2 Zero-Delay Progressive Concurrency Benchmark (`ttft_ms=0, chunk_delay_ms=0`)

Command:

```sh
./bin/gw-spike --bench-only --candidate both --concurrency 1,10,100,1000,5000 --rounds 5 --chunks 10 --shards 4
```

*(5 rounds per concurrency level, 10 SSE chunks/stream, 128 B payload/chunk, strict `stream_id` + FNV-1a checksum + single `[DONE]` verification on every stream; all rows `complete=true`, `err=0`, `corrupt=0`. **Aggregation note:** per-stage `p50`, `p95`, and `p99` values are the **medians of per-round `p50`/`p95`/`p99` percentiles** across `rounds`, measured with monotonic `std.perf.now_ns()`. Mid-flight FD sampling is disabled (`-`) during latency rounds; dedicated mid-flight FD sampling at `conc=5,000` is reported in §4.4.)*

| Concurrency | Target | Streams OK (Chunks) | TTFT p50 | TTFT p95 / p99 | Added TTFT p50 vs Direct | Total p50 | Peak Active | Queue Peak / End | Dials / Reuses | FDs (Start / Peak / End) | Peak RSS (`VmHWM`) |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | Direct | 5/5 (50/50) | `100.3 us` | `100.3 / 100.3 us` | — | `100.3 us` | — | `0 / 0 B` | — | `4 / - / 4` | `5.0 MiB` |
| 1 | Candidate A (`pipe`) | 5/5 (50/50) | `238.9 us` | `238.9 / 238.9 us` | `+138.6 us` (`0.139 ms`) | `238.9 us` | 1 | `16.0 KiB / 0 B` | — | `4 / - / 4` | `6.2 MiB` |
| 1 | **Candidate B (`dual`)** | 5/5 (50/50) | `144.3 us` | `144.3 / 144.3 us` | **`+43.9 us` (`0.044 ms`)** | `162.6 us` | 1 | `16.0 KiB / 0 B` | `3 / 3` | `4 / - / 4` | `6.9 MiB` |
| 10 | Direct | 50/50 (500/500) | `105.9 us` | `131.0 / 131.0 us` | — | `105.9 us` | — | `0 / 0 B` | — | `4 / - / 4` | `7.2 MiB` |
| 10 | Candidate A (`pipe`) | 50/50 (500/500) | `213.9 us` | `343.9 / 343.9 us` | `+108.0 us` (`0.108 ms`) | `213.9 us` | 10 | `32.0 KiB / 0 B` | — | `4 / - / 4` | `8.1 MiB` |
| 10 | **Candidate B (`dual`)** | 50/50 (500/500) | `236.0 us` | `258.8 / 258.8 us` | **`+130.1 us` (`0.130 ms`)** | `254.6 us` | 10 | `112.0 KiB / 0 B` | `15 / 43` | `4 / - / 4` | `9.3 MiB` |
| 100 | Direct | 500/500 (5,000/5,000) | `655.9 us` | `810.1 / 850.0 us` | — | `655.9 us` | — | `0 / 0 B` | — | `4 / - / 4` | `10.8 MiB` |
| 100 | Candidate A (`pipe`) | 500/500 (5,000/5,000) | `1,164.3 us` | `1,637.9 / 1,712.4 us` | `+508.3 us` (`0.508 ms`) | `1,164.3 us` | 100 | `32.0 KiB / 0 B` | — | `4 / - / 4` | `12.9 MiB` |
| 100 | **Candidate B (`dual`)** | 500/500 (5,000/5,000) | `1,097.5 us` | `1,283.0 / 1,341.7 us` | **`+441.5 us` (`0.442 ms`)** | `1,141.1 us` | 100 | `1,019.3 KiB / 0 B` | `116 / 392` | `4 / - / 4` | `16.2 MiB` |
| 1,000 | Direct | 5,000/5,000 (50,000/50,000) | `7.44 ms` | `8.77 / 9.00 ms` | — | `7.44 ms` | — | `0 / 0 B` | — | `4 / - / 4` | `32.0 MiB` |
| 1,000 | Candidate A (`pipe`) | 5,000/5,000 (50,000/50,000) | `10.99 ms` | `13.68 / 14.01 ms` | `+3.55 ms` | `10.99 ms` | 1,000 | `33.9 KiB / 0 B` | — | `4 / - / 4` | `51.6 MiB` |
| 1,000 | **Candidate B (`dual`)** | 5,000/5,000 (50,000/50,000) | `11.04 ms` | `13.55 / 14.11 ms` | **`+3.59 ms`** | `11.58 ms` | 1,000 | `14.3 MiB / 0 B` | `1,083 / 3,925` | `4 / - / 4` | `80.8 MiB` |
| 5,000 | Direct | 25,000/25,000 (250,000/250,000) | `40.00 ms` | `46.79 / 48.26 ms` | — | `40.00 ms` | — | `0 / 0 B` | — | `4 / - / 4` | `115.8 MiB` |
| 5,000 | Candidate A (`pipe`) | 25,000/25,000 (250,000/250,000) | `58.28 ms` | `68.02 / 70.53 ms` | `+18.28 ms` | `58.28 ms` | 4,508 | `48.0 KiB / 0 B` *(opaque)* | — | `4 / - / 4` | `179.2 MiB` |
| 5,000 | **Candidate B (`dual`)** | 25,000/25,000 (250,000/250,000) | `49.39 ms` | `57.83 / 60.80 ms` | **`+9.39 ms`** | `60.67 ms` | 4,973 | `58.3 MiB / 0 B` | `5,088 / 19,920` (`79.7%` reuse) | `4 / - / 4` | `316.8 MiB` |

*Note on zero-delay `conc=1,000..5,000` cold-burst latency:* Because the load generator submits all `N` cold TCP connects in a single synchronous loop on loopback before polling, direct latency itself climbs from `105.9 us` (`conc=10`) to `40.00 ms` (`conc=5,000`) due to `5,000` simultaneous kernel TCP handshakes (and `10,000` simultaneous handshakes / `20,000` sockets across client, proxy, and upstream on one host when proxied). Even under this connection storm and strict head-before-body accounting, Candidate B maintains **`79.7%` upstream keep-alive reuse** (`19,920` reuses vs `5,088` dials), delivers `250,000 / 250,000` `stream_id`- and checksum-verified chunks with `0` errors, beats Candidate A TTFT p50 by `8.90 ms`, and restores FDs cleanly to `4`.

### 4.3 Sustained 5,000-Stream Concurrent SSE Benchmark (`ttft_ms=50, chunk_delay_ms=20`)

To guarantee that **all `5,000` SSE streams overlap simultaneously** (`peak_active == 5,000`) and to isolate steady-state per-chunk streaming overhead from cold connection-storm setup, we benchmarked timed incremental SSE streams (`10` chunks * `20 ms` = `200 ms` body duration after `50 ms` TTFT):

```sh
./bin/gw-spike --bench-only --candidate both --concurrency 1,10,100 --rounds 5 --chunks 10 --ttft-ms 50 --chunk-delay-ms 20 --shards 4
./bin/gw-spike --bench-only --candidate both --concurrency 1000,5000 --rounds 2 --chunks 10 --ttft-ms 50 --chunk-delay-ms 20 --shards 4
```

*(All rows `complete=true`, `err=0`, `corrupt=0`, `fds=4/-/4`; per-stage `p50` values are medians of per-round `p50` percentiles.)*

| Concurrency | Target | Streams OK (Chunks) | TTFT p50 | Added TTFT p50 vs Direct | Total p50 | Streaming Span (`Total - TTFT`) | Peak Active | Queue Peak / End | Dials / Reuses | Peak RSS (`VmHWM`) |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | Direct | 5/5 (50/50) | `50.22 ms` | — | `250.88 ms` | `200.66 ms` | — | `0 / 0 B` | — | `5.1 MiB` |
| 1 | Candidate A (`pipe`) | 5/5 (50/50) | `50.32 ms` | `+92.7 us` (`0.093 ms`) | `251.13 ms` | `200.81 ms` | 1 | `16.0 KiB / 0 B` | — | `6.1 MiB` |
| 1 | **Candidate B (`dual`)** | 5/5 (50/50) | `50.41 ms` | **`+190.2 us` (`0.190 ms`)** | `251.13 ms` | `200.71 ms` | 1 | `16.0 KiB / 0 B` | `6 / 0` | `7.0 MiB` |
| 10 | Direct | 50/50 (500/500) | `50.19 ms` | — | `251.07 ms` | `200.88 ms` | — | `0 / 0 B` | — | `7.2 MiB` |
| 10 | Candidate A (`pipe`) | 50/50 (500/500) | `50.38 ms` | `+192.5 us` (`0.193 ms`) | `251.25 ms` | `200.87 ms` | 10 | `32.6 KiB / 0 B` | — | `7.8 MiB` |
| 10 | **Candidate B (`dual`)** | 50/50 (500/500) | `50.35 ms` | **`+158.1 us` (`0.158 ms`)** | `251.24 ms` | `200.89 ms` | 10 | `160.0 KiB / 0 B` | `58 / 0` | `8.8 MiB` |
| 100 | Direct | 500/500 (5,000/5,000) | `50.57 ms` | — | `252.72 ms` | `202.15 ms` | — | `0 / 0 B` | — | `10.4 MiB` |
| 100 | Candidate A (`pipe`) | 500/500 (5,000/5,000) | `51.46 ms` | `+894.4 us` (`0.894 ms`) | `253.43 ms` | `201.97 ms` | 100 | `50.4 KiB / 0 B` | — | `12.6 MiB` |
| 100 | **Candidate B (`dual`)** | 500/500 (5,000/5,000) | `51.27 ms` | **`+706.2 us` (`0.706 ms`)** | `253.35 ms` | `202.07 ms` | 100 | `1.56 MiB / 0 B` | `508 / 0` | `14.5 MiB` |
| 1,000 | Direct | 2,000/2,000 (20,000/20,000) | `61.79 ms` | — | `274.25 ms` | `212.46 ms` | — | `0 / 0 B` | — | `18.8 MiB` |
| 1,000 | Candidate A (`pipe`) | 2,000/2,000 (20,000/20,000) | `66.31 ms` | `+4.53 ms` | `274.25 ms` | `207.94 ms` | 1,000 | `100.8 KiB / 0 B` | — | `39.7 MiB` |
| 1,000 | **Candidate B (`dual`)** | 2,000/2,000 (20,000/20,000) | `58.70 ms` | **`-3.09 ms`** *(lower jitter than direct)* | `265.92 ms` | `207.22 ms` | 1,000 | `15.63 MiB / 0 B` | `2,008 / 0` | `56.7 MiB` |
| 5,000 | Direct | 10,000/10,000 (100,000/100,000) | `72.22 ms` | — | `299.17 ms` | `226.95 ms` | — | `0 / 0 B` | — | `114.0 MiB` |
| 5,000 | Candidate A (`pipe`) | 10,000/10,000 (100,000/100,000) | `105.13 ms` | `+32.90 ms` | `327.41 ms` | `222.29 ms` | **5,000** | `217.9 KiB / 0 B` *(opaque)* | — | `190.6 MiB` |
| 5,000 | **Candidate B (`dual`)** | 10,000/10,000 (100,000/100,000) | `90.54 ms` | **`+18.32 ms`** *(1.80x lower than A)* | `320.10 ms` | `229.55 ms` (`+2.61 ms` / 10 chunks = **`~261 us/chunk`**) | **5,000** | **`78.125 MiB / 0 B`** (`<= 256 MiB`) | `10,008 / 0` | `252.1 MiB` |

*Shared-host timed TTFT variability and Phase 7 sign-off caveat:* Timed incremental SSE runs on a shared multi-tenant test host exhibit noisy-neighbor scheduling jitter: across repeated 5-round timed runs on the shared host, observed added p50 end-to-end TTFT ranged from `+158–190 us` up to `~675–882 us` at concurrency `1` and `100` (see `conc=100` above at `+706.2 us`). It is important to distinguish **steady-state per-chunk streaming overhead** (`~261 us/chunk` across `5,000` overlapping streams; `Streaming Span = Total - TTFT` within `0.1–2.6 ms` across `10` chunks) from **end-to-end TTFT** (which also includes TCP connect/accept handshakes and scheduler wakeups on a shared host). While zero-delay runs consistently show `+43.9 us` / `+130.1 us` / `+441.5 us` added p50 TTFT at `conc=1 / 10 / 100`, **final `< 0.5 ms` (`500 us`) p50 added TTFT sign-off requires an uncontended dedicated benchmark run in Phase 7**.

*Why timed incremental SSE runs report `reuses=0` while zero-delay runs report `79.7%` reuse:* In zero-delay mode (`ttft_ms=0, chunk_delay_ms=0`), `SyntheticUpstream` emits complete HTTP/1.1 keep-alive responses via `StreamAction.Respond`, allowing `ClientReactorCore` to pool and reuse upstream connections (`19,920` reuses / `5,088` dials at `conc=5,000`). In timed incremental pacing mode, `SyntheticUpstream` uses Blood `0.0.23`'s `StreamAction.StartSse`, which calls `drop_rx(mut c)` and `c.enter_upgraded()` (`pkg/http` `h1/conn.blood:529–545`) with no public API to return an upgraded stream socket to HTTP/1.1 keep-alive, so the synthetic upstream sends `Connection: close` and `ClientReactorCore` properly closes and re-dials on each stream (`reuses=0`). Real production chunked keep-alive upstreams reuse pooled sockets across requests as verified by the zero-delay pool path.

### 4.4 Dedicated Mid-Flight FD Peak Probe at 5,000 Active Streams (`--sample-peak-fds`)

Command:

```sh
./bin/gw-spike --bench-only --candidate both --concurrency 5000 --rounds 1 --chunks 10 --ttft-ms 50 --chunk-delay-ms 20 --shards 4 --sample-peak-fds
```

| Target | Streams OK (Chunks) | Peak Active | FDs (Start / Mid-Flight Peak / End) | Queue Peak / End | TTFT p50 | Total p50 | Peak RSS (`VmHWM`) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Direct | 5,000/5,000 (50,000/50,000) | — | `4 / 10,024 / 4` | `0 / 0 B` | `86.92 ms` | `305.79 ms` | `52.2 MiB` |
| Candidate A (`pipe`) | 5,000/5,000 (50,000/50,000) | **5,000** | `4 / 20,036 / 4` | `216.3 KiB / 0 B` *(opaque)* | `97.84 ms` (`+10.92 ms`) | `315.89 ms` | `134.2 MiB` |
| **Candidate B (`dual`)** | 5,000/5,000 (50,000/50,000) | **5,000** | **`4 / 20,044 / 4`** | **`78.125 MiB / 0 B`** (`<= 256 MiB`) | **`88.95 ms`** (`+2.02 ms`) | `322.04 ms` | `210.6 MiB` |

Key takeaways across all benchmarks:
- Candidate B sustains **`5,000` simultaneously active SSE streams** (`peak_active = 5,000`, `20,044` simultaneously open process FDs verified mid-flight returning strictly to `4` after drain) with **`0` errors**, **`0` corrupted chunks**, and exact `stream_id` + single `[DONE]` integrity.
- Candidate B stays well below the `< 0.5 ms` p50 target on zero-delay steady-state proxying (`+43.9 us` at `conc=1`, `+130.1 us` at `conc=10`, `+441.5 us` at `conc=100`) and maintains `~261 us/chunk` incremental streaming overhead even at `5,000` simultaneous streams, while shared-host timed 5-round end-to-end TTFT showed noisy-neighbor variability up to `~675–882 us` at `conc=1/100` (so final `< 0.5 ms` p50 added TTFT sign-off is explicitly gated on an uncontended dedicated benchmark run in Phase 7).
- Candidate B's peak reserved queue memory at `5,000` concurrent streams is exactly **`78.125 MiB`** (`81,920,000` bytes = `5,000 * 16 KiB` read credits under head-before-body accounting), staying safely below the `256 MiB` global ceiling and returning to **`0 B`** after drain.
- Candidate B outperforms Candidate A on TTFT at `conc=1`, `conc=100`, and `conc=5,000` (`conc=5,000` zero-delay: `+9.39 ms` vs `+18.28 ms`; `conc=5,000` sustained timed: `+18.32 ms` vs `+32.90 ms`, `1.80x` better) because Candidate B's O(dirty) `pump_queue` avoids `Exchange`'s O(N) per-turn `st.pipes` refill scan.

## 5. Decision

**Adopt Candidate B (`gw.proxy.DualReactorServer`) as Blood Gateway's production streaming transport architecture for Phase 3.**

Although a single-poller design (Candidate A) would be preferable if functionally equivalent, Blood `0.0.23`'s `http.PipeLane.Live` fails two non-negotiable gateway safety and reliability requirements:
1. It strips `http.ClientError` in `PipeAction.OpenFailed` (`server/pipe.blood:347–353, 639, 645, 750`), making billing-safe pre-commit `POST` connect-error failover impossible without risking double-billing on ambiguous post-write HTTP/TLS resets.
2. It hardcodes `64 KiB` / `256 KiB` per-stream pull watermarks inside `server/exchange.blood:493–494` without exposing queued byte counts to `PipeLane.refill`, preventing enforcement of the `48 KiB` per-stream cap and the `256 MiB` global memory ceiling.

Candidate B passes **all 15 live correctness scenarios** and all `gw.proxy` raw-wire/lifecycle regression tests (including TLS 1.3 post-write POST truncation ambiguity, 36 KiB large-header head-before-body streaming over HTTP & TLS 1.3, strict `GlobalQueueBudget` accounting on 37.5 KiB bodyless `204`/`304`/`HEAD`, `HEAD` `Content-Length` preservation via `Body.SizedEmpty`, admission `503`s and parser `400`s at `64 B`/`128 B`/`1,024 B`, out-of-band `BodyIdle` cancellation under 100% saturated `4,096` command spill, all-shard startup barrier and immediate runtime shard-failure propagation, `17,324` genuine backpressure pauses with `65,536 B` sustained downstream socket queue occupancy at exact `204,800 / 204,800 B -> 0 B`, strict `0`-FD leak recovery, and live TLS 1.3 HTTPS upstream SSE), sustains **`5,000` simultaneously active SSE streams** with zero errors and zero corruption, delivers sub-`0.5 ms` zero-delay TTFT and `~261 us/chunk` streaming overhead (with final uncontended `< 0.5 ms` p50 TTFT sign-off scheduled in Phase 7), and requires zero patches to Blood `0.0.23`.

### Conditions to Revisit Candidate A in Future Blood Toolchains

Candidate A could be re-evaluated only if a future Blood `pkg/http` release adds:
1. Full `ClientError` classification (or distinct pre-write `ConnectFailed` vs post-write `TransportReset`/`TlsClosed`) on `PipeAction.OpenFailed`.
2. Configurable per-stream pull watermarks (`<= 48 KiB`) and exact queued-byte / flush-delta reporting on `PipeLane.refill`.
3. O(dirty) event-driven refill dispatch (eliminating the O(N) `st.pipes` scan) and non-blocking DNS resolution.

## 6. Phase 3 Production Tuning Constants & Integration Notes

### 6.1 Transport Defaults (`gw.proxy.TransportConfig`)

| Constant / Field | Default Value | Rationale |
|---|---|---|
| `shards` (`DEFAULT_SHARDS`) | `4` (scale to physical cores up to `64`) | `SO_REUSEPORT` via `http.listen_reuseport_on(addr, port)` with all-shard startup barrier |
| `max_conns_per_shard` (`DEFAULT_MAX_CONNS_PER_SHARD`) | `2,048` (`8,192` total across 4 shards) | Supports `5,000` active SSE streams + connection churn headroom |
| `max_global_queue_bytes` (`DEFAULT_MAX_GLOBAL_QUEUE_BYTES`) | `268,435,456` (`256 MiB`) | Hard lock-free atomic ceiling (`GlobalQueueBudget`) across all shards, SSE heads/bodies, bodyless replies, and error replies |
| `per_stream_queue_cap_bytes` (`DEFAULT_PER_STREAM_QUEUE_CAP_BYTES`) | `49,152` (`48 KiB`) | `5,000 * 48 KiB = 240,000 KiB = 234.375 MiB <= 256 MiB`, leaving `21.625 MiB` headroom |
| `read_chunk_bytes` (`DEFAULT_READ_CHUNK_BYTES`) | `16,384` (`16 KiB`) | Balances syscall batching vs credit granularity (`5,000 * 16 KiB = 78.125 MiB` peak active read credits) |
| `DEFAULT_CHANNEL_CAPACITY` | `8,192` (power of 2) | Lock-free ring buffer per shard direction (`cmd_ch` / `ev_ch`) |
| `DEFAULT_MAX_SPILL_ITEMS` | `4,096` | Hard cap on BOTH inbound command spill and outbound completion spill (reclaiming credits and aborting excess streams cleanly) |
| `max_idle_per_host` (`DEFAULT_MAX_IDLE_PER_HOST`) | `128` per shard (`512` total across 4 shards) | High keep-alive reuse without exhausting upstream connection limits |
| `max_idle_total` (`DEFAULT_MAX_IDLE_TOTAL`) | `512` per shard (`2,048` total across 4 shards) | Bounds idle outbound FDs per shard |
| `allow_http` | `false` | Fail-closed; explicit opt-in required for plaintext local/internal upstreams |
| `allow_private_ips` | `false` | Fail-closed SSRF guard; explicit opt-in required for private/loopback targets |
| `connect_timeout_ms` (`DEFAULT_CONNECT_TIMEOUT_MS`) | `5,000 ms` | Fast pre-commit failover on dead provider endpoints |
| `headers_timeout_ms` (`DEFAULT_HEADERS_TIMEOUT_MS`) | `30,000 ms` | Accommodates long-thinking LLM TTFT before timing out |
| `idle_timeout_ms` (`DEFAULT_IDLE_TIMEOUT_MS`) | `30,000 ms` | Bounds stalled SSE streams and idle pooled sockets |
| `FailoverPolicy.retry_ambiguous_post` | `false` | Prevents double-billing on post-write HTTP resets, header timeouts, and `RequestError.Tls` unless caller explicitly opts in |

### 6.2 Phase 3 Operational Prerequisites & Honest HTTPS/TLS Boundary

1. **OS limits for 5,000+ concurrent SSE streams:** Configure `nofile >= 65536` (each proxied stream consumes 2 FDs in the gateway plus listener/epoll/waker FDs), `net.core.somaxconn >= 4096`, and a wide ephemeral port range (`net.ipv4.ip_local_port_range`).
2. **Outbound HTTPS & `tls.TrustStore` wiring vs. Blood `0.0.23` unaudited TLS boundary:** `DualReactorServer.bind_with_roots` accepts an explicit `Option<std.sync.Shared<tls.TrustStore>>` (with lazy `tls.TrustStore.system()` loading when `.None` is passed for an `https://` upstream) and is live-verified end-to-end against controlled TLS 1.3 HTTPS upstreams with `allow_http = false` (healthy SSE streaming, 36 KiB large headers, post-write POST truncation ambiguity blocking duplicate fallback POSTs, and fail-closed `502` rejection on untrusted roots). However, per [`README.md`](../../README.md), Blood `0.0.23`'s TLS and cryptography stacks (`std.crypto`, `pkg/tls`, `pkg/http/tls`) are **unaudited** and not for untrusted production boundaries: Phase 3 production deployments before an audited Blood release must terminate inbound HTTPS at an audited reverse proxy and originate production outbound HTTPS through an audited local egress gateway/service-mesh sidecar (with Blood Gateway speaking loopback HTTP to that sidecar), or wait for audited Blood TLS releases.
3. **Phase 2 integration:** Wire `AttemptGuard` transitions (`advance_to_fallback`, `mark_succeeded`, `mark_completed_status`, `mark_client_disconnected`, `on_upstream_failure`) directly into Phase 2's router circuit-breaker state machine, concurrency permits, and atomic budget reserve/reconcile/release ledger.
