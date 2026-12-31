"""pipeline_health: hourly check that the pipeline is healthy, without changing anything.

`loader health` fails the task (exit code 1) when the last load of a table failed, when a
table has had no successful load for 26 hours, or when the Kafka consumer lag is too high.
The task log lists every check. It takes the `warehouse` pool: DuckDB has a single writer.
"""

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

from datalab_pipeline import REPO, WAREHOUSE_POOL, command

with DAG(
    dag_id="pipeline_health",
    description="Failed loads, RAW freshness and Kafka lag",
    schedule="@hourly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    default_args={"retries": 0, "cwd": str(REPO)},
    dagrun_timeout=timedelta(minutes=10),
    tags=["datalab", "monitoring"],
) as dag:
    BashOperator(
        task_id="health_check",
        bash_command=command(
            "loader", "health", "--max-age-hours", "26", "--max-kafka-lag", "50000"
        ),
        pool=WAREHOUSE_POOL,
    )
