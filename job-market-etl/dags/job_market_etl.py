from __future__ import annotations

from pathlib import Path

from airflow.decorators import dag, task
from pendulum import datetime

from include.scripts.extract import extract_jobs
from include.scripts.load import (
    dq_no_duplicate_fact_jobs,
    dq_non_null_titles,
    run_schema,
    upsert_fact_jobs,
    upsert_raw_jobs,
)
from include.scripts.transform import transform_jobs


@dag(
    start_date=datetime(2025, 1, 1),
    schedule="@hourly",
    catchup=False,
    default_args={"owner": "job-market", "retries": 2},
    tags=["job-market", "etl"],
)
def job_market_etl():
    @task
    def init_schema(postgres_conn_id: str = "postgres_default") -> None:
        schema_path = Path("/usr/local/airflow/include/sql/schema.sql")
        schema_sql = schema_path.read_text(encoding="utf-8")
        run_schema(conn_id=postgres_conn_id, schema_sql=schema_sql)

    @task
    def extract(search: str | None = "data", limit: int = 200) -> list[dict]:
        return extract_jobs(search=search, limit=limit)

    @task
    def stage_raw(raw_jobs: list[dict], postgres_conn_id: str = "postgres_default") -> int:
        return upsert_raw_jobs(conn_id=postgres_conn_id, raw_jobs=raw_jobs)

    @task
    def transform(raw_jobs: list[dict]) -> list[dict]:
        return transform_jobs(raw_jobs)

    @task
    def load(cleaned_jobs: list[dict], postgres_conn_id: str = "postgres_default") -> int:
        return upsert_fact_jobs(conn_id=postgres_conn_id, cleaned_jobs=cleaned_jobs)

    @task
    def dq_checks(postgres_conn_id: str = "postgres_default") -> None:
        dq_non_null_titles(conn_id=postgres_conn_id)
        dq_no_duplicate_fact_jobs(conn_id=postgres_conn_id)

    init_schema_task = init_schema()
    raw = extract()
    staged = stage_raw(raw_jobs=raw)
    cleaned = transform(raw_jobs=raw)
    loaded = load(cleaned_jobs=cleaned)
    dq = dq_checks()

    init_schema_task >> raw
    raw >> staged
    raw >> cleaned
    cleaned >> loaded >> dq
    staged >> dq


job_market_etl()
