"""bank_daily: one simulated business day, end to end (ADR 0009).

simulate_day -> load every PostgreSQL table      \
             -> publish_authorizations -> load card_authorizations -> dbt_compile -> health_check

Triggered by hand (`just airflow-trigger`): each run advances the simulated calendar, so a
schedule would keep growing the source while nobody looks. One load task per YAML file of the
loader; all loads share the single-slot `warehouse` pool (DuckDB has one writer).
"""

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param, TriggerRule

from datalab_pipeline import REPO, WAREHOUSE_POOL, command, table_specs

DBT = ("--project-dir", "dbt", "--profiles-dir", "dbt")

with DAG(
    dag_id="bank_daily",
    description="Simulate a business day, load it, transform it, check it",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    params={
        "days": Param(1, type="integer", minimum=1, maximum=7, description="days to simulate"),
        "events": Param(
            10_000, type="integer", minimum=1, maximum=1_000_000, description="authorizations"
        ),
    },
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1), "cwd": str(REPO)},
    tags=["datalab"],
) as dag:
    simulate_day = BashOperator(
        task_id="simulate_day",
        bash_command=command("datagen", "mutate", "--days", "{{ params.days }}"),
    )
    publish_authorizations = BashOperator(
        task_id="publish_authorizations",
        bash_command=command("datagen", "stream", "--events", "{{ params.events }}"),
    )
    dbt_compile = BashOperator(
        task_id="dbt_compile",
        # Offline until Snowflake (phase 3): `dbt build` replaces it then.
        bash_command=command("dbt", "deps", *DBT) + " && " + command("dbt", "compile", *DBT),
    )
    health_check = BashOperator(
        task_id="health_check",
        bash_command=command("loader", "health"),
        pool=WAREHOUSE_POOL,
        retries=0,
        # Runs even when a load failed: it reports what is wrong, and fails the run.
        trigger_rule=TriggerRule.ALL_DONE,
    )

    simulate_day >> publish_authorizations
    for table in table_specs():
        load = BashOperator(
            task_id=f"load_{table.name}",
            bash_command=command("loader", "run", "--table", table.name),
            pool=WAREHOUSE_POOL,
        )
        upstream = publish_authorizations if table.source_type == "kafka" else simulate_day
        upstream >> load >> dbt_compile
    dbt_compile >> health_check
