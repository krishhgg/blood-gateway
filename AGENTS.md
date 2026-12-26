# Blood Gateway agent and contributor guide

## Toolchain and build commands

Blood Gateway is written in Blood (`toolchain: "0.0.23"` in `workspace.blood`).

```sh
export PATH="$HOME/.blood/bin:$PATH"
blood check
blood test
blood lint
blood build gateway.main -o ./bin/blood-gateway
```

## Engineering standards

- Keep every change in a small, single-purpose pull request branched from `main` (or its parent PR branch in a stack).
- Never commit secrets, `.env` files, private host addresses, or local scratch databases.
- Prefer Blood first-party packages (`http`, `sql`, `sql.sqlite`, `sql.pg`, `otel`, `metrics`, `mcp`, `ratelimit`, `cache`, `verify`, `yaml`, `toml`, `regex`) over ad-hoc reimplementations.
- Do not leave placeholder implementations, mock-only integrations, or skipped verification steps.
- Use controlled synthetic upstreams for all tests and benchmarks. Do not make paid API calls in tests or CI.

## Verification skills and upkeep

Once added to this repository, every PR must maintain and run the project's verification skills:

- **End-to-end verification:** `.cursor/skills/verify-blood-gateway/SKILL.md` (added in Phase 3 once the gateway binary serves live traffic). Update the skill and its `features/` map in the same PR whenever a user-facing feature is added, changed, or removed.
- **Formal verification:** `.cursor/skills/verify-blood-gateway-formal/SKILL.md` (added in Phase 2 covering routing/circuit-breaker, atomic budget reservation, and concurrency permit invariants with Blood `pkg/verify`). Re-run and sync whenever a PR touches verified state-machine code.
- Never weaken a test, invariant, or feature check to make it pass. If a check fails, fix the root cause in the app or update a drifted verification step with proof.

## Pull request checklist

Every PR description must report:
1. Value: measurable improvement delivered.
2. Evidence: exact commands run and observed results.
3. Risk: what could break that current checks would not catch.
4. Complexity: confirmation that no simpler design meets the requirements.
5. Consensus: independent code review attribution against the reviewed head SHA and verdict.
