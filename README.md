# LC-MS Bioanalytical Data Pipeline — AWS

> End-to-end automated pipeline for ingesting raw LC-MS instrument data into AWS,
> validating analytical data integrity, transforming it into structured formats,
> and exposing it via REST APIs integrated with LIMS and SDMS platforms.

---

## Architecture Overview

```
Instrument Output Dir / S3 Raw Prefix
          │
          ▼
┌─────────────────────┐
│  FileDiscoverer     │  ← Watches local dirs or S3 raw/ prefix
└────────┬────────────┘
         │
         ▼
┌─────────────────────┐
│  LCMSValidator      │  ← File format, metadata, chromatogram, spectrum checks
└────────┬────────────┘
         │  Valid files only
         ▼
┌─────────────────────┐
│  LCMSIngestor       │  ← SHA-256 dedup → S3 raw bucket + JSON sidecar + archive
└────────┬────────────┘
         │
         ▼
┌─────────────────────┐
│  LCMSParser         │  ← CSV / mzML / mzXML / vendor binary stubs
└────────┬────────────┘
         │
         ▼
┌─────────────────────┐
│  LCMSTransformer    │  ← Normalize, enrich, QC flag derivation
└────────┬────────────┘
         │
         ▼
┌─────────────────────┐
│  LCMSLoader         │  ← Parquet → S3 processed/ + PostgreSQL upsert
└────────┬────────────┘
         │
         ▼
┌─────────────────────┐
│  AuditLogger        │  ← pipeline_audit_log table (lineage + observability)
└────────┬────────────┘
         │
         ▼
┌─────────────────────┐
│  FastAPI (api.py)   │  ← /runs, /peaks, /lims/sync, /sdms/register endpoints
└─────────────────────┘
```

**Airflow DAG** (`lcms_pipeline_dag.py`) orchestrates all stages on a 30-min schedule.

---

## Repository Structure

```
project1_lcms_aws/
├── src/
│   ├── config.py          # Centralized config (env vars with safe defaults)
│   ├── validator.py       # File, metadata, chromatogram, spectrum validation
│   ├── ingestor.py        # S3 ingestion with SHA-256 dedup + metadata tagging
│   ├── pipeline.py        # Main ETL orchestrator (discover→validate→parse→transform→load)
│   └── api.py             # FastAPI REST API (LIMS/SDMS integration endpoints)
├── dags/
│   └── lcms_pipeline_dag.py   # Airflow DAG (30-min schedule)
├── sql/
│   └── schema.sql         # PostgreSQL schema (lcms_runs, lcms_peaks, audit_log, views)
├── tests/
│   └── test_pipeline.py   # Unit tests (validator, ingestor, parser, transformer)
├── Dockerfile
├── docker-compose.yml
└── requirements.txt
```

---

## Quick Start

### Prerequisites
- Docker & Docker Compose
- AWS credentials (S3 buckets pre-created)
- PostgreSQL (provided via docker-compose)

### 1. Clone and configure

```bash
git clone <repo>
cd project1_lcms_aws

cp .env.example .env
# Edit .env with your AWS credentials and bucket names
```

### 2. Start services

```bash
docker compose up -d
# API: http://localhost:8000
# Airflow: http://localhost:8080 (admin/admin)
# PostgreSQL: localhost:5432
```

### 3. Run tests

```bash
docker compose exec lcms-api pytest /app/tests/ -v
```

### 4. Trigger a manual ingestion

```bash
curl -X POST http://localhost:8000/ingest \
  -H "Content-Type: application/json" \
  -d '{"files": ["/mnt/instrument-output/run001.csv"], "metadata": [{"sample_id": "AB001-QC-042", "instrument_id": "waters_xevo", "acquisition_date": "2025-06-01T09:00:00", "operator": "jsmith", "project_code": "AB001", "method_name": "RPLC_POS_30min"}]}'
```

---

## Key Design Decisions

| Decision | Rationale |
|---|---|
| SHA-256 content-addressed deduplication | Prevents re-ingestion of identical files after instrument re-export |
| JSON sidecar files alongside raw S3 objects | SDMS and LIMS can read metadata without querying our DB |
| Parquet partitioned by project/date | Enables Athena ad-hoc queries without full table scans |
| Postgres upsert with ON CONFLICT | Safe to re-run pipeline without creating duplicate records |
| Airflow `max_active_runs=1` | Prevents concurrent pipeline runs from conflicting on shared state |

---

## Environment Variables

| Variable | Description | Default |
|---|---|---|
| `AWS_REGION` | AWS region | `us-east-1` |
| `LCMS_RAW_BUCKET` | S3 bucket for raw files | `lcms-raw-data` |
| `LCMS_PROCESSED_BUCKET` | S3 bucket for Parquet | `lcms-processed-data` |
| `DB_HOST` | PostgreSQL host | `postgres` |
| `LIMS_BASE_URL` | LIMS REST API base URL | — |
| `LIMS_API_KEY` | LIMS API bearer token | — |
| `SDMS_BASE_URL` | SDMS REST API base URL | — |
| `SDMS_API_KEY` | SDMS API bearer token | — |

---

## API Endpoints

| Method | Path | Description |
|---|---|---|
| `GET` | `/health` | Liveness probe |
| `POST` | `/ingest` | Trigger file ingestion (async) |
| `GET` | `/runs` | List runs (filterable by project, instrument, date) |
| `GET` | `/runs/{run_id}` | Run details + presigned S3 Parquet links |
| `GET` | `/runs/{run_id}/peaks` | Integrated peak results for a run |
| `POST` | `/lims/sync` | Pull LIMS sample manifest → back-fill run metadata |
| `POST` | `/sdms/register` | Register completed run with SDMS |
