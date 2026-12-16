#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MODE="all"
RUN_LOAD=0

for arg in "$@"; do
  case "$arg" in
    backend|frontend|all) MODE="$arg" ;;
    --load) RUN_LOAD=1 ;;
    *) echo "Usage: $0 [all|backend|frontend] [--load]" >&2; exit 2 ;;
  esac
done

run_backend() {
  echo "==> Backend: ruff format --check"
  (cd "$ROOT/backend" && uv run ruff format --check .)
  echo "==> Backend: ruff check"
  (cd "$ROOT/backend" && uv run ruff check .)
  echo "==> Backend: mypy (strict)"
  (cd "$ROOT/backend" && uv run mypy)
  if [[ "$RUN_LOAD" -eq 1 ]]; then
    echo "==> Backend: pytest (all including load)"
    (cd "$ROOT/backend" && uv run pytest)
  else
    echo "==> Backend: pytest (unit + integration)"
    (cd "$ROOT/backend" && uv run pytest -m "not load")
  fi
}

run_frontend() {
  echo "==> Frontend: lint"
  (cd "$ROOT/frontend" && npm run lint)
  echo "==> Frontend: typecheck"
  (cd "$ROOT/frontend" && npm run typecheck)
  echo "==> Frontend: test"
  (cd "$ROOT/frontend" && npm test -- --run)
  echo "==> Frontend: build"
  (cd "$ROOT/frontend" && npm run build)
}

if [[ "$MODE" == "all" || "$MODE" == "backend" ]]; then
  run_backend
fi
if [[ "$MODE" == "all" || "$MODE" == "frontend" ]]; then
  run_frontend
fi

echo "==> Verification PASSED ($MODE)"
