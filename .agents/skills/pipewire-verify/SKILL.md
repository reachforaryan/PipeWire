---
name: pipewire-verify
description: >-
  Use before declaring any PipeWire task, milestone or review done: runs the full
  local quality gate (ruff format/lint, mypy strict, pytest unit+integration,
  frontend lint/typecheck/tests/build) via scripts/verify.sh and explains how to
  run subsets and interpret failures.
---

# PipeWire verification gate

Single entry point from the repo root:

```bash
scripts/verify.sh            # everything except slow load tests
scripts/verify.sh --load     # also runs tests marked `load` (memory growth, big payloads)
scripts/verify.sh backend    # backend only
scripts/verify.sh frontend   # frontend only
```

What it runs:

| Step | Command (cwd) |
|------|---------------|
| Format | `uv run ruff format --check .` (backend) |
| Lint | `uv run ruff check .` (backend) |
| Types | `uv run mypy` (backend, strict, config in pyproject) |
| Tests | `uv run pytest -m "not load"` (backend) |
| Frontend lint | `npm run lint` (frontend) |
| Frontend types | `npm run typecheck` (frontend) |
| Frontend tests | `npm test -- --run` (frontend) |
| Frontend build | `npm run build` (frontend) |

## Rules

- A task is not done while any step fails. Fix the cause; never add `# type: ignore`,
  `noqa`, `skip`, or `xfail` to get green without a written justification on the
  same line.
- Run the subset closest to your change first (`uv run pytest tests/unit/test_x.py -x`),
  then the full gate before reporting.
- Dependencies are installed with `uv sync` (backend) and `npm ci` (frontend). The
  sandbox has no network: installing new packages needs an elevated command and must
  be justified in AGENTS.md's dependency rules.
- If a test is flaky, treat it as a bug: find the race or the unbounded wait.
