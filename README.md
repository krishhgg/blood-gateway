# Blood Gateway

**One native binary for AI routing, observability, and evaluations.**

Written in [Blood](https://blood-lang.org). Today this repository contains the Blood `0.0.23` workspace baseline, the `gw.*` package graph, pure domain contracts in `gw.core` (typed IDs, exact checked nanoUSD money and pricing math, canonical AI request/response/stream/error models, and commit/budget/telemetry lifecycle records), locked Phase 1 dependencies, and reproducible offline and PostgreSQL 16 CI. The full v1.0 release is being built across phased PRs to deliver sub-millisecond proxying, multi-provider failover, streaming SSE at thousands of concurrent requests, live trace inspection, cost budgets, exact and semantic caching, and parallel evaluations with zero Python or Node runtime overhead.

> **Status:** Active build-out toward v1.0. Baseline workspace, CLI, domain contracts, and offline/PostgreSQL CI are live; config loading, persistence, provider protocol adapters, HTTP streaming proxy, observability, evaluations, embedded dashboard, MCP server, SDKs, and public benchmarks are shipping in small reviewed PRs.

## Quickstart

Fetch locked dependencies, verify the workspace offline, and build the native binary with Blood `0.0.23`:

```sh
blood pkg fetch
BLOOD_OFFLINE=1 blood pkg fetch --offline
BLOOD_OFFLINE=1 blood check
BLOOD_OFFLINE=1 blood test --frozen
BLOOD_OFFLINE=1 blood lint --frozen
BLOOD_OFFLINE=1 blood build gateway.main -o ./bin/blood-gateway --frozen
./bin/blood-gateway version
```

Once the proxy server lands in Phase 3, route any OpenAI-compatible client through Blood Gateway in passthrough mode by changing only `base_url` while keeping your existing `OPENAI_API_KEY` unchanged:

```python
from openai import OpenAI

client = OpenAI(base_url="http://127.0.0.1:8787/v1")
```

To enforce gateway-issued virtual keys, tenant budgets, and RBAC instead of credential passthrough, pass a virtual key as `api_key`:

```python
from openai import OpenAI

client = OpenAI(
    base_url="http://127.0.0.1:8787/v1",
    api_key="bgw_your_virtual_key",
)
```

## Planned v1.0 scope

| Category | Capabilities |
| --- | --- |
| **Gateway** | OpenAI, Anthropic, Gemini, Ollama, local OpenAI-compatible servers, and custom adapters; streaming SSE; tool calling; structured outputs; multimodal; embeddings; intelligent routing, load balancing, and fallbacks; retries, timeouts, and circuit breakers; RPM/TPM/concurrency limits; org/project/user budgets; exact and semantic caching; configurable PII and secret redaction; virtual keys and RBAC. |
| **Observability** | Real-time trace explorer, request/response inspector, agent tool-call timelines, token and cost dashboards, nanosecond TTFT, p50/p90/p95/p99 latency percentiles, error analysis, provider/model comparisons, OpenTelemetry (W3C + OTLP export and ingest), configurable data retention. |
| **Evaluations** | Parallel runner, versioned datasets, immutable prompt versions, deterministic HTTP/SSE fixture replay, cached model and tool replay, built-in/script/webhook custom evaluators, LLM-as-judge, regression detection, side-by-side model comparisons, CI exit codes, HTML/Markdown/JSON/JUnit reports. |
| **Architecture** | Single native Blood binary, embedded `bsqlite` (WAL), optional PostgreSQL, embedded self-hosted dashboard, CLI and MCP server, TypeScript and Python SDKs, Docker and standalone deployment. |

## Performance targets

- Under 0.5 ms added gateway overhead
- 5,000 concurrent streaming SSE requests from one native binary
- Low idle memory and compact stripped binary size
- Public reproducible benchmarks comparing against LiteLLM, Langfuse, and Promptfoo on controlled synthetic upstreams

## Security note

Blood `0.0.23` is pre-alpha. Its built-in TLS and cryptography stacks (`std.crypto`, `std.hash` BLAKE3, `pkg/tls`, `pkg/tls/io`, `pkg/http/tls`) are unaudited and are **not for production use**. Until audited Blood releases ship, production deployments must not depend on Blood's TLS or cryptography across any of these boundaries:

1. **Inbound TLS.** Do not expose Blood's TLS listener directly to the public internet. Terminate inbound HTTPS at an audited reverse proxy (such as Caddy, Nginx, or Envoy) and forward to Blood Gateway over loopback or a trusted private link.
2. **Outbound HTTPS upstreams.** Outbound HTTPS requests from Blood use Blood's unaudited TLS stack. A conventional HTTP `CONNECT` proxy only tunnels ciphertext and still runs Blood's client-side TLS. Replacing Blood's TLS for production egress requires terminating and originating TLS at an audited local egress gateway or service mesh sidecar (with Blood speaking plain HTTP over loopback to that sidecar), or waiting for audited Blood releases.
3. **PostgreSQL authentication and transport.** Connections made via `sql.pg` run Blood's unaudited cryptography for SCRAM-SHA-256 authentication and optional TLS. Tunneling TCP through stunnel, Envoy, or a service mesh protects transport but still executes Blood's SCRAM implementation during authentication. For production deployments before an audited Blood release, isolate PostgreSQL on a trusted private network with non-SCRAM authentication boundaries enforced outside Blood's crypto (for example mutual-TLS proxy authentication or trusted local peer boundaries), use embedded SQLite, or wait for audited Blood releases.

## License

MIT. See [LICENSE](LICENSE).
