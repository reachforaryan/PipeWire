---
name: pipewire-review
description: >-
  Use when performing an independent code review of PipeWire changes (backend,
  protocol, client, dashboard, tests, benchmarks). Provides the project-specific
  checklist for correctness, concurrency, memory bounds, security, error handling,
  performance and test quality, and the required findings format.
---

# PipeWire independent review

You are reviewing, not rewriting. Read the spec (`PipeWire_Project_Spec.md`),
`AGENTS.md`, `docs/architecture.md` and `docs/protocol.md` first, then the diff or
files in scope. Run `scripts/verify.sh` yourself; do not trust claims that it passes.

## Checklist

**Spec conformance** — Does the change implement what the spec and contracts say,
fully? Flag mocks/placeholders on required paths, features claimed in docs but not
implemented/tested (especially resumability and performance claims).

**Memory bounds** — Any unbounded queue, list, dict, bytearray, `.read()` of a whole
body, `b"".join` over a stream, registry that never evicts, or log/event buffer
without a cap? Budget acquired/released symmetrically on all paths?

**Concurrency** — Shared mutable state touched by more than one task? Compressor
shared across streams? Missing `await` / un-awaited coroutine? Tasks created without
keeping a reference or without cancellation on teardown? `CancelledError`
swallowed? Races between terminal transitions (complete vs cancel vs disconnect)?
Multiple writers on one WebSocket? Blocking CPU work on the event loop?

**Integrity** — Sequence gaps/duplicates/out-of-order detected? CRC checked before
data is used? Final SHA-256 + byte count verified at both server and receiver?
Truncated zstd frame detected? Completion explicit (no "completed" without verify)?

**Security** — Producer/consumer tokens checked with `hmac.compare_digest`; tokens
never logged or returned by inspect endpoints; size limits enforced before
allocation; frame size limits configured in uvicorn; no secrets committed; CORS
restricted by config; input models validated (pydantic) with bounds.

**Errors & observability** — Every failure maps to a stable error `code`, is logged
with stream_id (structured), counted in metrics, and surfaced to clients before
close. No bare `except`. Dashboard shows real backend values only.

**Performance** — Per-chunk overhead reasonable (no per-chunk JSON for data, no
copies of large buffers without need, `memoryview` where it helps)? Executor
bounded?

**Tests** — Do tests assert behaviour (not just "no exception")? Bounded waits
(`asyncio.timeout`)? Flaky timing assumptions? Edge cases: empty stream, 1-byte
stream, exact chunk boundary, unknown length, max frame size, cancel before data.

**Simplicity** — Unneeded abstractions, dependencies or dead code (use the
`ponytail-review` lens).

## Output format

Group findings by severity: `CRITICAL` (data loss/corruption, unbounded memory,
security hole, spec requirement missing), `MAJOR` (incorrect behaviour in edge case,
race, missing test for required behaviour), `MINOR` (maintainability, naming), `NIT`.
Each finding: `path:line — problem — concrete fix`. End with a verdict:
`APPROVE`, `APPROVE WITH FIXES` (only MINOR/NIT) or `CHANGES REQUIRED`.
