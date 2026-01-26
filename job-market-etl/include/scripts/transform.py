from __future__ import annotations

import html
import re
from typing import Any


_DEFAULT_SKILLS = [
    "python",
    "sql",
    "airflow",
    "docker",
    "kubernetes",
    "aws",
    "gcp",
    "azure",
    "spark",
    "hadoop",
    "dbt",
    "snowflake",
    "bigquery",
    "postgres",
    "mysql",
    "mongodb",
    "pandas",
    "numpy",
    "tableau",
    "power bi",
    "metabase",
]


_tag_re = re.compile(r"<[^>]+>")
_ws_re = re.compile(r"\s+")


def strip_html(text: str | None) -> str:
    if not text:
        return ""
    unescaped = html.unescape(text)
    no_tags = _tag_re.sub(" ", unescaped)
    return _ws_re.sub(" ", no_tags).strip()


def extract_skills(text: str, extra_skills: list[str] | None = None) -> list[str]:
    haystack = f" {text.lower()} "
    skills = list(_DEFAULT_SKILLS)
    if extra_skills:
        skills.extend(extra_skills)

    found: set[str] = set()
    for s in skills:
        token = s.lower().strip()
        if not token:
            continue
        if f" {token} " in haystack:
            found.add(token)

    return sorted(found)


def normalize_location(location: str | None) -> tuple[str, bool, str | None]:
    if not location:
        return ("Unknown", False, None)

    loc = location.strip()
    is_remote = bool(re.search(r"remote", loc, flags=re.IGNORECASE))

    country_code = None
    m = re.search(r"\b([A-Z]{2})\b", loc)
    if m:
        country_code = m.group(1)

    return (loc, is_remote, country_code)


def transform_raw_job(raw: dict[str, Any]) -> dict[str, Any]:
    payload = raw.get("payload") or {}
    description = strip_html(payload.get("description"))

    location_name, is_remote, country_code = normalize_location(payload.get("candidate_required_location"))

    tags = payload.get("tags") or []
    tags_text = " ".join([str(t) for t in tags])
    skills = extract_skills(f"{description} {tags_text}")

    return {
        "source": raw.get("source"),
        "source_job_id": raw.get("source_job_id"),
        "job_title": payload.get("title") or "Unknown",
        "job_url": payload.get("url"),
        "description_text": description,
        "posted_at": payload.get("publication_date"),
        "company_name": payload.get("company_name") or "Unknown",
        "company_domain": None,
        "location_name": location_name,
        "country_code": country_code,
        "is_remote": is_remote,
        "skills": skills,
    }


def transform_jobs(raw_jobs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [transform_raw_job(r) for r in raw_jobs]
