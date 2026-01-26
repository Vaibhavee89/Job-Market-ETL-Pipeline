CREATE SCHEMA IF NOT EXISTS job_market;

CREATE TABLE IF NOT EXISTS job_market.raw_jobs (
    id BIGSERIAL PRIMARY KEY,
    source TEXT NOT NULL,
    source_job_id TEXT NOT NULL,
    extracted_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    payload JSONB NOT NULL,
    UNIQUE (source, source_job_id)
);

CREATE TABLE IF NOT EXISTS job_market.dim_company (
    company_id BIGSERIAL PRIMARY KEY,
    company_name TEXT NOT NULL,
    company_domain TEXT,
    UNIQUE (company_name)
);

CREATE TABLE IF NOT EXISTS job_market.dim_location (
    location_id BIGSERIAL PRIMARY KEY,
    location_name TEXT NOT NULL,
    country_code TEXT,
    is_remote BOOLEAN,
    UNIQUE (location_name)
);

CREATE TABLE IF NOT EXISTS job_market.dim_skill (
    skill_id BIGSERIAL PRIMARY KEY,
    skill_name TEXT NOT NULL,
    UNIQUE (skill_name)
);

CREATE TABLE IF NOT EXISTS job_market.fact_jobs (
    job_id BIGSERIAL PRIMARY KEY,
    source TEXT NOT NULL,
    source_job_id TEXT NOT NULL,
    job_title TEXT NOT NULL,
    job_url TEXT,
    description_text TEXT,
    posted_at TIMESTAMPTZ,
    company_id BIGINT REFERENCES job_market.dim_company(company_id),
    location_id BIGINT REFERENCES job_market.dim_location(location_id),
    extracted_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (source, source_job_id)
);

CREATE TABLE IF NOT EXISTS job_market.bridge_job_skill (
    job_id BIGINT NOT NULL REFERENCES job_market.fact_jobs(job_id) ON DELETE CASCADE,
    skill_id BIGINT NOT NULL REFERENCES job_market.dim_skill(skill_id),
    PRIMARY KEY (job_id, skill_id)
);
