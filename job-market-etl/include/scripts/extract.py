from __future__ import annotations

from dataclasses import dataclass
from typing import Any
import requests


@dataclass(frozen=True)
class ExtractedJob:
    source: str
    source_job_id: str
    payload: dict[str, Any]


def fetch_remotive_jobs(search: str | None = None, limit: int = 200) -> list[ExtractedJob]:
    params: dict[str, Any] = {}
    if search:
        params["search"] = search

    r = requests.get("https://remotive.com/api/remote-jobs", params=params, timeout=30)
    r.raise_for_status()
    data = r.json()

    jobs: list[ExtractedJob] = []
    for j in data.get("jobs", [])[:limit]:
        job_id = str(j.get("id"))
        if not job_id or job_id == "None":
            continue
        jobs.append(ExtractedJob(source="remotive", source_job_id=job_id, payload=j))

    return jobs


def extract_jobs(search: str | None = None, limit: int = 200) -> list[dict[str, Any]]:
    extracted = fetch_remotive_jobs(search=search, limit=limit)
    return [
        {"source": j.source, "source_job_id": j.source_job_id, "payload": j.payload}
        for j in extracted
    ]
