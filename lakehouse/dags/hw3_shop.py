from pathlib import Path
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from airflow.providers.trino.hooks.trino import TrinoHook
import pendulum
from datetime import timedelta

SQL_DIR = Path("/opt/hw3/sql")

@dag(
    dag_id = "hw3_shop",
    start_date = pendulum.datetime(2026, 3, 1, tz = "UTC"),
    end_date = pendulum.datetime(2026, 7, 11, tz = "UTC"),
    schedule = "@daily",
    catchup = True,
    max_active_runs = 1,
    default_args = {
            "retries": 2,
            "retry_delay": timedelta(minutes = 5)
        }
    )

def pipeline():

    @task
    def staging():
        sql = (SQL_DIR / "staging.sql").read_text(encoding="utf-8")
        hook = TrinoHook(trino_conn_id="trino_shop")
        hook.run(sql, split_statements=True)

    @task
    def intermediate():
        sql = (SQL_DIR / "intermediate.sql").read_text(encoding="utf-8")
        hook = TrinoHook(trino_conn_id="trino_shop")
        hook.run(sql, split_statements=True)

    @task
    def facts():
        day = get_current_context()["ds"]
        sql = (SQL_DIR / "facts.sql").read_text(encoding="utf-8")
        hook = TrinoHook(trino_conn_id="trino_shop")
        hook.run(sql.replace("{{ ds }}", day), split_statements=True)


    @task
    def dimensions():
        sql = (SQL_DIR / "dimensions.sql").read_text(encoding="utf-8")
        hook = TrinoHook(trino_conn_id="trino_shop")
        hook.run(sql, split_statements=True) 

    @task
    def check_day():
        day = get_current_context()["ds"]
        sql = (SQL_DIR / "check_day.sql").read_text(encoding="utf-8")
        hook = TrinoHook(trino_conn_id="trino_shop")

        errors = hook.get_records(sql.replace("{{ ds }}", day))

        if errors:
            raise Exception(f"Data quality degraded. Day: {day}, Reason: {errors}")


    stg = staging()
    inter = intermediate()
    fact = facts()
    dims = dimensions()
    check = check_day()

    stg >> inter >> fact >> dims >> check


pipeline()
