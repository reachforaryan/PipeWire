# PipeWire — Engineering Rules for Agents

This repository implements **PipeWire**, a self-hosted, real-time data streaming
and compression engine specified in `PipeWire_Project_Spec.md`.

## 1. Architecture & Directory Conventions

See `docs/architecture.md` and `docs/protocol.md` for the authoritative contracts.

- `backend/src/pipewire/core/` — transport-free streaming engine (chunks, codecs,
  bounded buffers, pipeline stages, stream runtime, stream manager). **Must not
  import FastAPI, Starlette, or uvicorn.**
- `backend/src/pipewire/protocol.py` — binary/JSON WebSocket wire framing shared
  by server and Python client.
- `backend/src/pipewire/observability/` — structured JSON logging, Prometheus
  metrics (per-app `CollectorRegistry`), and live snapshot builder.
- `backend/src/pipewire/api/` — FastAPI REST + WebSocket endpoints and Pydantic
  schemas.
- `backend/src/pipewire/client.py`, `cli.py` — async Python producer/consumer
  client and CLI.
- `backend/src/pipewire/server.py` — uvicorn runner with graceful shutdown.
- `backend/tests/{unit,integration,load}/` — pytest test suites.
- `backend/bench/` — reproducible benchmark harness and report generator.
- `frontend/` — React + TypeScript + Vite observability dashboard.
- `scripts/verify.sh` — single verification gate for the entire repo.

## 2. Coding Standards

- **Python 3.12+** (compatible with 3.12–3.14), `from __future__ import annotations`,
  strict `mypy`, `ruff format` and `ruff check` with zero warnings.
- **TypeScript strict mode**, ESLint + Prettier/Vite build clean, zero `any` on
  API/snapshot types.
- Keep modules focused, cohesive, and free of speculative abstractions or dead code.
- Never use `b"".join(...)` over an entire stream or unbounded `asyncio.Queue()`.
- Never swallow `asyncio.CancelledError`.

## 3. Testing Requirements

- Every core module has unit tests that run without a network connection.
- Integration tests run against a **real uvicorn server** on an ephemeral port
  using `websockets` + `httpx` (never rely on Starlette's synchronous `TestClient`
  for WebSocket streaming tests).
- Load tests (`@pytest.mark.load`) verify memory stays bounded as stream size
  grows beyond the configured buffer budget.
- All async waits in tests must be bounded with `asyncio.timeout(...)`.
- Never mark tests `skip` or `xfail` to hide failures.

## 4. Dependency Management

- Backend managed by `uv` (`backend/pyproject.toml` + `uv.lock`).
- Frontend managed by `npm` (`frontend/package.json` + `package-lock.json`).
- Keep dependencies minimal and well-maintained. Do not add Redis, message
  brokers, or heavy frameworks not required by the spec.

## 5. Git Workflow

- Do not commit, push, or perform destructive git operations without explicit
  user approval.
- Keep changes clean, formatted, and scoped to the current milestone.

## 6. Security Constraints

- Producer and consumer tokens are random secrets (`secrets.token_urlsafe(32)`),
  verified with `hmac.compare_digest`, never logged, and never returned by
  inspect/list/snapshot endpoints.
- Enforce `max_frame_bytes`, `max_chunk_size`, `max_active_streams`,
  `max_consumers_per_stream`, and `global_buffer_bytes` before allocation.
- Restrict CORS via `PIPEWIRE_CORS_ORIGINS`.
- Never commit secrets, `.env` files, or credentials.

## 7. Performance & Memory Expectations

- Memory usage must remain bounded regardless of total stream size.
- Slow consumers must trigger backpressure (producer awaits) and never cause
  unbounded queue growth; consumers exceeding `slow_consumer_timeout_s` are
  detached with error code `slow_consumer`.
- CPU-bound compression/hashing of large chunks runs in a bounded
  `ThreadPoolExecutor`, never blocking the event loop.
- Never publish invented benchmark numbers; every reported number must come
  from `backend/bench/run.py` on recorded hardware.

## 8. Rules for Agents Modifying Files

- Respect module ownership in `docs/architecture.md`. Do not edit files owned
  by another active agent without coordinating through the orchestrator.
- Load the relevant project skill in `.agents/skills/` before modifying that
  subsystem (`streaming-backpressure`, `zstd-streaming`, `websocket-lifecycle`,
  `streaming-benchmarks`, `pipewire-review`, `pipewire-verify`).
- Run `scripts/verify.sh` (or its relevant subset) before reporting completion.

## 9. Definition of Done

A milestone is done only when:
1. All requirements for the milestone are implemented without mocks or placeholders.
2. `scripts/verify.sh` passes with zero errors.
3. Independent review (`pipewire-review`) has been completed and all CRITICAL/MAJOR
   findings are resolved.
4. Documentation accurately reflects implemented and tested behavior (never claim
   unimplemented features such as stream resumability).
