# Unified commands — identical on Windows (PowerShell) and Linux/CI (sh).
# `just` alone lists the recipes.

set windows-shell := ["powershell.exe", "-NoLogo", "-NoProfile", "-Command"]

dbt_dir := "dbt"

# List recipes
default:
    @just --list --unsorted

# --- setup ----------------------------------------------------------------

# First-time setup: install Python deps from the lockfile and the git hooks
setup: sync hooks-install

# Install the exact dependency set from uv.lock
sync:
    uv sync --locked

# Install pre-commit and pre-push hooks
hooks-install:
    uv run --frozen pre-commit install

# --- quality --------------------------------------------------------------

# Format Python code and apply safe lint fixes
fmt:
    uv run --frozen ruff format .
    uv run --frozen ruff check --fix .

# Lint Python (ruff) and SQL (sqlfluff), without modifying files
lint:
    uv run --frozen ruff check .
    uv run --frozen ruff format --check .
    uv run --frozen sqlfluff lint . --processes 0

# Static type check (mypy strict)
typecheck:
    uv run --frozen mypy

# Unit tests (no external service)
test:
    uv run --frozen pytest -m "not integration"

# Parse the dbt project (offline, no warehouse connection); skipped until phase 5
dbt-parse:
    {{ if path_exists(dbt_dir / "dbt_project.yml") == "true" { "uv run --frozen dbt parse --project-dir " + dbt_dir + " --profiles-dir " + dbt_dir } else { "echo 'dbt-parse: no dbt project yet, skipped'" } }}

# Run every pre-commit hook on the whole repository
hooks:
    uv run --frozen pre-commit run --all-files

# Everything CI checks, locally
check: lint typecheck test dbt-parse
