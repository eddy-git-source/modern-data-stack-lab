"""Trigger an Airflow DAG run through the scheduler, wait for it, print its tasks.

Unlike `airflow dags test`, the run goes through the scheduler and the LocalExecutor, so
pools apply (the `warehouse` pool serialises DuckDB writers). Exit code 0 only on success.
Usage: python scripts/airflow_run.py bank_daily [--timeout-minutes 20]
"""

import argparse
import json
import subprocess
import sys
import time
from datetime import UTC, datetime
from typing import Any

CONTAINER = "datalab-airflow"
RUNNING = {"queued", "running"}


def airflow(*args: str) -> str:
    """Run the Airflow CLI in the container; return its standard output."""
    result = subprocess.run(  # noqa: S603 - fixed executable, arguments from this script
        ["docker", "exec", CONTAINER, "airflow", *args],  # noqa: S607 - docker from PATH
        capture_output=True,
        text=True,
        check=True,
    )
    return result.stdout


def _json(output: str) -> Any:
    """The CLI's `-o json` output (warnings and logs go to stderr)."""
    return json.loads(output)


def run_state(dag_id: str, run_id: str) -> str:
    runs = _json(airflow("dags", "list-runs", dag_id, "-o", "json"))
    return next((r["state"] for r in runs if r["run_id"] == run_id), "queued")


def task_lines(dag_id: str, run_id: str) -> list[str]:
    tasks = _json(airflow("tasks", "states-for-dag-run", dag_id, run_id, "-o", "json"))
    tasks.sort(key=lambda t: t.get("start_date") or "~")
    return [f"  {t['task_id']:<28} {t['state']}" for t in tasks]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dag_id")
    parser.add_argument("--timeout-minutes", type=float, default=20.0)
    args = parser.parse_args()
    run_id = f"manual__cli_{datetime.now(UTC):%Y%m%dT%H%M%S}"
    airflow("dags", "trigger", args.dag_id, "--run-id", run_id)
    print(f"{args.dag_id}: run {run_id} triggered", flush=True)
    started = time.monotonic()
    state = "queued"
    while state in RUNNING:
        if time.monotonic() - started > args.timeout_minutes * 60:
            print(f"timeout after {args.timeout_minutes} min (state {state})")
            return 1
        time.sleep(10)
        state = run_state(args.dag_id, run_id)
    print(f"{args.dag_id}: {state} in {time.monotonic() - started:.0f} s")
    print("\n".join(task_lines(args.dag_id, run_id)))
    return 0 if state == "success" else 1


if __name__ == "__main__":
    sys.exit(main())
