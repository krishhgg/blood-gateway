# Blood Gateway

**One native binary for AI routing, observability, and evaluations.**

Written in [Blood](https://blood-lang.org). Change one line (`base_url`) in your OpenAI, Anthropic, or Gemini SDK to get sub-millisecond proxying, multi-provider failover, streaming SSE at thousands of concurrent requests, live trace inspection, cost budgets, exact and semantic caching, and parallel evaluations with zero Python or Node runtime overhead.

> **Status:** Active build-out toward v1.0. Baseline workspace and CLI are live; gateway, observability, evaluations, embedded dashboard, MCP server, SDKs, and public benchmarks are shipping in small reviewed PRs.

## Quickstart

Build the native binary with Blood `0.0.23`:

```sh
blood check
blood test
blood build gateway.main -o ./bin/blood-gateway
./bin/blood-gateway version
```

Once the proxy server lands in Phase 3, switch any OpenAI-compatible client with one line:

```python
from openai import OpenAI

client = OpenAI(
    base_url="http://127.0.0.1:8787/v1",
    api_key="bgw_your_virtual_key",
)
```

## What Blood Gateway replaces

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

Blood `0.0.23` is pre-alpha and its built-in TLS stack is unaudited. For public internet deployments, terminate inbound TLS behind a hardened reverse proxy (such as Caddy, Nginx, or Envoy) in front of Blood Gateway.

## License

MIT. See [LICENSE](LICENSE).
