# Unified commands — identical on Windows (PowerShell) and Linux/CI (sh).
# `just` alone lists the recipes. Variables from .env are loaded automatically.

set windows-shell := ["powershell.exe", "-NoLogo", "-NoProfile", "-Command"]
set dotenv-load := true

dbt_dir := "dbt"
compose := "docker compose -f source_db/compose.yaml"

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

# Create .env from .env.example (generates the local PostgreSQL password)
env-init:
    uv run --frozen python scripts/init_env.py

# --- source database (PostgreSQL in Docker) --------------------------------

# Start PostgreSQL and wait until it is healthy
db-up:
    {{ compose }} up -d --wait

# Stop PostgreSQL (data is kept in the volume)
db-down:
    {{ compose }} down

# DESTRUCTIVE: stop PostgreSQL and delete its volume (all local source data)
db-destroy:
    {{ compose }} down -v

# Open psql in the container
db-psql:
    {{ compose }} exec postgres psql -U {{ env("POSTGRES_USER", "bank") }} -d {{ env("POSTGRES_DB", "bank") }}

# Disk usage of the source database
db-size:
    {{ compose }} exec postgres psql -U {{ env("POSTGRES_USER", "bank") }} -d {{ env("POSTGRES_DB", "bank") }} -c "select pg_size_pretty(pg_database_size(current_database())) as db_size"

# --- card authorization stream (Kafka in Docker, ADR 0008) -----------------

kafka_bin := "docker exec datalab-kafka /opt/kafka/bin"

# Start Kafka (single node, KRaft) and wait until it is healthy
kafka-up:
    {{ compose }} --profile streaming up -d --wait kafka

# Stop Kafka (messages are kept in the volume)
kafka-down:
    {{ compose }} --profile streaming stop kafka

# DESTRUCTIVE: stop Kafka and delete its volume (all messages and consumer offsets)
kafka-destroy:
    {{ compose }} --profile streaming rm -s -f -v kafka
    docker volume rm datalab_kafkadata

# List topics with their partitions
kafka-topics:
    {{ kafka_bin }}/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --describe

# Consumer groups: committed offsets and lag per partition
kafka-lag:
    {{ kafka_bin }}/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:9092 --describe --all-groups

# --- data generator ----------------------------------------------------------

# Rebuild the source with a volume profile (S, M, L); add --force to replace existing data
seed size="S" *args="":
    uv run --frozen datagen seed --size {{ size }} {{ args }}

# Simulate the next business day(s): new/late transactions, corrections, deletions, moves
mutate days="1":
    uv run --frozen datagen mutate --days {{ days }}

# Apply pending source schema migrations (new columns)
evolve:
    uv run --frozen datagen evolve

# Publish card authorizations of the next simulated day to Kafka, e.g. `just stream 50000`
stream events="10000" *args="":
    uv run --frozen datagen stream --events {{ events }} {{ args }}

# Row counts and generator state
db-stats:
    uv run --frozen datagen stats

# --- loader (PostgreSQL -> Parquet -> local DuckDB until Snowflake, phase 4b) ----

# Load tables, e.g. `just load --table transactions --mode incremental` or `just load --all`
load *args:
    uv run --frozen loader run {{ args }}

# Latest loads from the audit table
load-status:
    uv run --frozen loader status

# Validate the YAML configuration of the loader
load-check:
    uv run --frozen loader check-config

# Delete the local warehouse and staged files (destructive, local only)
load-reset:
    uv run --frozen python -c "import shutil; shutil.rmtree('data/stage', True); import pathlib; [p.unlink() for p in pathlib.Path('data').glob('local_warehouse.duckdb*')]"

# Pipeline checks: failed loads, RAW freshness, Kafka lag (exit code 1 if one fails)
health *args:
    uv run --frozen loader health {{ args }}

# --- orchestration (Airflow in Docker, ADR 0009) ----------------------------

airflow_compose := compose + " --profile streaming --profile orchestration"
airflow_exec := "docker exec datalab-airflow airflow"

# Build the image and start Airflow (with PostgreSQL and Kafka); UI on http://127.0.0.1:8080
airflow-up:
    {{ airflow_compose }} up -d --build --wait airflow

# Stop Airflow (its metadata stays in PostgreSQL)
airflow-down:
    {{ airflow_compose }} stop airflow

# Follow the Airflow logs (scheduler, DAG processor, API server)
airflow-logs:
    {{ airflow_compose }} logs -f --tail 100 airflow

# Trigger a DAG run, e.g. `just airflow-trigger bank_daily`
airflow-trigger dag="bank_daily":
    {{ airflow_exec }} dags trigger {{ dag }}

# Trigger a DAG run through the scheduler, wait for it and show its tasks (fails if it fails)
airflow-run dag="bank_daily":
    uv run --frozen python scripts/airflow_run.py {{ dag }}

# Debug: run a DAG in one process, without the scheduler (pools do not apply)
airflow-test dag="bank_daily":
    {{ airflow_exec }} dags test {{ dag }}

# Latest runs of a DAG and their state
airflow-runs dag="bank_daily":
    {{ airflow_exec }} dags list-runs {{ dag }}

# DAG files that do not import
airflow-errors:
    {{ airflow_exec }} dags list-import-errors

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

# Integration tests (needs PostgreSQL: `just db-up`); uses a separate datagen_test database
test-integration:
    uv run --frozen pytest -m integration

# --- dbt (offline commands need no Snowflake connection) --------------------

# Install dbt packages from packages.yml / package-lock.yml
dbt-deps:
    uv run --frozen dbt deps --project-dir {{ dbt_dir }} --profiles-dir {{ dbt_dir }}

# Parse the dbt project (offline)
dbt-parse: dbt-deps
    uv run --frozen dbt parse --project-dir {{ dbt_dir }} --profiles-dir {{ dbt_dir }}

# Compile models and tests to SQL with static analysis (offline)
dbt-compile: dbt-deps
    uv run --frozen dbt compile --project-dir {{ dbt_dir }} --profiles-dir {{ dbt_dir }}

# Run any dbt command, e.g. `just dbt build --select staging` (needs Snowflake)
dbt *args:
    uv run --frozen dbt {{ args }} --project-dir {{ dbt_dir }} --profiles-dir {{ dbt_dir }}

# Run every pre-commit hook on the whole repository
hooks:
    uv run --frozen pre-commit run --all-files

# Everything CI checks, locally (without integration tests)
check: lint typecheck test dbt-compile
