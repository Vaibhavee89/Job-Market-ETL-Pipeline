from __future__ import annotations

from typing import Any

from airflow.providers.postgres.hooks.postgres import PostgresHook


def run_schema(conn_id: str, schema_sql: str) -> None:
    hook = PostgresHook(postgres_conn_id=conn_id)
    hook.run(schema_sql)


def upsert_raw_jobs(conn_id: str, raw_jobs: list[dict[str, Any]]) -> int:
    hook = PostgresHook(postgres_conn_id=conn_id)

    sql = """
    INSERT INTO job_market.raw_jobs (source, source_job_id, payload)
    VALUES (%(source)s, %(source_job_id)s, %(payload)s::jsonb)
    ON CONFLICT (source, source_job_id)
    DO UPDATE SET
        payload = EXCLUDED.payload,
        extracted_at = now();
    """

    if not raw_jobs:
        return 0

    hook.run(sql, parameters=raw_jobs)
    return len(raw_jobs)


def _upsert_dim_company(hook: PostgresHook, company_name: str, company_domain: str | None) -> int:
    sql = """
    INSERT INTO job_market.dim_company (company_name, company_domain)
    VALUES (%(company_name)s, %(company_domain)s)
    ON CONFLICT (company_name)
    DO UPDATE SET
        company_domain = COALESCE(EXCLUDED.company_domain, job_market.dim_company.company_domain)
    RETURNING company_id;
    """
    row = hook.get_first(sql, parameters={"company_name": company_name, "company_domain": company_domain})
    return int(row[0])


def _upsert_dim_location(hook: PostgresHook, location_name: str, country_code: str | None, is_remote: bool | None) -> int:
    sql = """
    INSERT INTO job_market.dim_location (location_name, country_code, is_remote)
    VALUES (%(location_name)s, %(country_code)s, %(is_remote)s)
    ON CONFLICT (location_name)
    DO UPDATE SET
        country_code = COALESCE(EXCLUDED.country_code, job_market.dim_location.country_code),
        is_remote = COALESCE(EXCLUDED.is_remote, job_market.dim_location.is_remote)
    RETURNING location_id;
    """
    row = hook.get_first(
        sql,
        parameters={
            "location_name": location_name,
            "country_code": country_code,
            "is_remote": is_remote,
        },
    )
    return int(row[0])


def _upsert_dim_skill(hook: PostgresHook, skill_name: str) -> int:
    sql = """
    INSERT INTO job_market.dim_skill (skill_name)
    VALUES (%(skill_name)s)
    ON CONFLICT (skill_name)
    DO UPDATE SET skill_name = EXCLUDED.skill_name
    RETURNING skill_id;
    """
    row = hook.get_first(sql, parameters={"skill_name": skill_name})
    return int(row[0])


def upsert_fact_jobs(conn_id: str, cleaned_jobs: list[dict[str, Any]]) -> int:
    if not cleaned_jobs:
        return 0

    hook = PostgresHook(postgres_conn_id=conn_id)

    inserted = 0
    for j in cleaned_jobs:
        company_id = _upsert_dim_company(hook, j["company_name"], j.get("company_domain"))
        location_id = _upsert_dim_location(
            hook,
            j["location_name"],
            j.get("country_code"),
            j.get("is_remote"),
        )

        job_sql = """
        INSERT INTO job_market.fact_jobs (
            source, source_job_id, job_title, job_url, description_text, posted_at,
            company_id, location_id
        )
        VALUES (
            %(source)s, %(source_job_id)s, %(job_title)s, %(job_url)s, %(description_text)s,
            NULLIF(%(posted_at)s, '')::timestamptz,
            %(company_id)s, %(location_id)s
        )
        ON CONFLICT (source, source_job_id)
        DO UPDATE SET
            job_title = EXCLUDED.job_title,
            job_url = EXCLUDED.job_url,
            description_text = EXCLUDED.description_text,
            posted_at = EXCLUDED.posted_at,
            company_id = EXCLUDED.company_id,
            location_id = EXCLUDED.location_id,
            extracted_at = now()
        RETURNING job_id;
        """

        row = hook.get_first(
            job_sql,
            parameters={
                "source": j["source"],
                "source_job_id": j["source_job_id"],
                "job_title": j["job_title"],
                "job_url": j.get("job_url"),
                "description_text": j.get("description_text"),
                "posted_at": j.get("posted_at") or "",
                "company_id": company_id,
                "location_id": location_id,
            },
        )
        job_id = int(row[0])

        skills = j.get("skills") or []
        for s in skills:
            skill_id = _upsert_dim_skill(hook, s)
            bridge_sql = """
            INSERT INTO job_market.bridge_job_skill (job_id, skill_id)
            VALUES (%(job_id)s, %(skill_id)s)
            ON CONFLICT DO NOTHING;
            """
            hook.run(bridge_sql, parameters={"job_id": job_id, "skill_id": skill_id})

        inserted += 1

    return inserted


def dq_no_duplicate_fact_jobs(conn_id: str) -> None:
    hook = PostgresHook(postgres_conn_id=conn_id)
    sql = """
    SELECT source, source_job_id, COUNT(*)
    FROM job_market.fact_jobs
    GROUP BY 1, 2
    HAVING COUNT(*) > 1
    LIMIT 1;
    """
    row = hook.get_first(sql)
    if row:
        raise ValueError(f"Duplicate fact_jobs rows found for key: {row[0]} / {row[1]}")


def dq_non_null_titles(conn_id: str) -> None:
    hook = PostgresHook(postgres_conn_id=conn_id)
    sql = """
    SELECT COUNT(*)
    FROM job_market.fact_jobs
    WHERE job_title IS NULL OR job_title = '';
    """
    row = hook.get_first(sql)
    if row and int(row[0]) > 0:
        raise ValueError(f"fact_jobs contains {row[0]} rows with null/empty job_title")
