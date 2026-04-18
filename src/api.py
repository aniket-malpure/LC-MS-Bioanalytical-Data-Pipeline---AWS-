"""
api.py — FastAPI REST API layer for the LC-MS Bioanalytical Data Pipeline.

Endpoints:
  POST /ingest              — Trigger ingestion of a list of files
  GET  /runs                — List processed LC-MS runs (filterable)
  GET  /runs/{run_id}       — Get run details + S3 links
  GET  /runs/{run_id}/peaks — Get peak table for a run
  POST /lims/sync           — Pull sample manifest from LIMS and enrich runs
  POST /sdms/register       — Register a completed run with the SDMS
  GET  /health              — Health check
"""

import logging
from datetime import datetime
from typing import Any, Dict, List, Optional

import boto3
import httpx
import psycopg2
import psycopg2.extras
from fastapi import BackgroundTasks, Depends, FastAPI, HTTPException, Query, status
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

from config import config
from pipeline import LCMSPipeline

logger = logging.getLogger(__name__)

app = FastAPI(
    title="LC-MS Bioanalytical Data Pipeline API",
    description=(
        "REST API providing programmatic access to LC-MS run data, "
        "LIMS/SDMS integration, and pipeline triggers."
    ),
    version="1.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET", "POST"],
    allow_headers=["*"],
)


# ---------------------------------------------------------------------------
# Pydantic models
# ---------------------------------------------------------------------------

class IngestRequest(BaseModel):
    files: List[str] = Field(..., description="S3 keys or local paths to ingest")
    metadata: Optional[List[Dict[str, Any]]] = Field(
        None, description="Per-file metadata dicts (same order as files)"
    )


class IngestResponse(BaseModel):
    total: int
    succeeded: int
    failed: int
    elapsed_seconds: float


class RunSummary(BaseModel):
    run_id: str
    sample_id: str
    instrument_id: str
    project_code: str
    acquisition_date: str
    method_name: str
    operator: str
    processed_at: Optional[str]


class PeakResult(BaseModel):
    compound_name: str
    area: Optional[float]
    height: Optional[float]
    rt_observed: Optional[float]
    sn_ratio: Optional[float]


class LIMSSyncResponse(BaseModel):
    synced_samples: int
    errors: List[str]


class SDMSRegisterRequest(BaseModel):
    run_id: str
    study_id: str
    assay_type: str


# ---------------------------------------------------------------------------
# Database dependency
# ---------------------------------------------------------------------------

def get_db():
    try:
        conn = psycopg2.connect(config.database.dsn, cursor_factory=psycopg2.extras.RealDictCursor)
        yield conn
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------

@app.get("/health", tags=["ops"])
def health():
    """Liveness probe used by Docker / Kubernetes."""
    return {"status": "healthy", "timestamp": datetime.utcnow().isoformat()}


@app.post("/ingest", response_model=IngestResponse, tags=["pipeline"])
def trigger_ingest(
    request: IngestRequest,
    background_tasks: BackgroundTasks,
):
    """
    Trigger asynchronous ingestion of LC-MS files.
    Files can be local paths or S3 URIs.
    """
    if len(request.files) > config.pipeline.batch_size * 10:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Batch too large. Max {config.pipeline.batch_size * 10} files per request.",
        )

    meta_list = request.metadata or [{} for _ in request.files]
    if len(meta_list) != len(request.files):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="metadata list length must match files list length",
        )

    pairs = list(zip(request.files, meta_list))

    # Run pipeline in the background so the API returns immediately
    def _run():
        pipeline = LCMSPipeline()
        pipeline.run(pairs)

    background_tasks.add_task(_run)

    return IngestResponse(
        total=len(request.files),
        succeeded=0,  # Async — check audit log for final counts
        failed=0,
        elapsed_seconds=0.0,
    )


@app.get("/runs", response_model=List[RunSummary], tags=["data"])
def list_runs(
    project_code: Optional[str] = Query(None),
    instrument_id: Optional[str] = Query(None),
    from_date: Optional[str] = Query(None, description="ISO date, e.g. 2025-01-01"),
    to_date: Optional[str] = Query(None, description="ISO date, e.g. 2025-12-31"),
    limit: int = Query(100, le=1000),
    conn=Depends(get_db),
):
    """List processed LC-MS runs with optional filters."""
    where_clauses, params = [], []

    if project_code:
        where_clauses.append("project_code = %s")
        params.append(project_code)
    if instrument_id:
        where_clauses.append("instrument_id = %s")
        params.append(instrument_id)
    if from_date:
        where_clauses.append("acquisition_date >= %s")
        params.append(from_date)
    if to_date:
        where_clauses.append("acquisition_date <= %s")
        params.append(to_date)

    where_sql = ("WHERE " + " AND ".join(where_clauses)) if where_clauses else ""
    params.append(limit)

    with conn.cursor() as cur:
        cur.execute(
            f"SELECT * FROM lcms_runs {where_sql} ORDER BY acquisition_date DESC LIMIT %s",
            params,
        )
        rows = cur.fetchall()

    return [RunSummary(**dict(r)) for r in rows]


@app.get("/runs/{run_id}", tags=["data"])
def get_run(run_id: str, conn=Depends(get_db)):
    """Get full details for a single LC-MS run, including S3 Parquet links."""
    with conn.cursor() as cur:
        cur.execute("SELECT * FROM lcms_runs WHERE run_id = %s", (run_id,))
        row = cur.fetchone()

    if not row:
        raise HTTPException(status_code=404, detail=f"Run '{run_id}' not found")

    run = dict(row)

    # Generate presigned S3 URLs for Parquet data files
    s3 = boto3.client("s3", region_name=config.aws.region)
    run["parquet_links"] = {}
    for table in ("chromatogram", "spectrum", "peak_table"):
        project = run.get("project_code", "")
        acq = str(run.get("acquisition_date", ""))[:10].replace("-", "/")
        key = f"processed/{project}/{acq}/{run_id}/{table}.parquet"
        try:
            url = s3.generate_presigned_url(
                "get_object",
                Params={"Bucket": config.aws.processed_bucket, "Key": key},
                ExpiresIn=3600,
            )
            run["parquet_links"][table] = url
        except Exception:
            run["parquet_links"][table] = None

    return run


@app.get("/runs/{run_id}/peaks", response_model=List[PeakResult], tags=["data"])
def get_peaks(run_id: str, conn=Depends(get_db)):
    """Return integrated peak results for a specific LC-MS run."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT compound_name, area, height, rt_observed, sn_ratio "
            "FROM lcms_peaks WHERE run_id = %s ORDER BY compound_name",
            (run_id,),
        )
        rows = cur.fetchall()

    if not rows:
        raise HTTPException(status_code=404, detail=f"No peaks found for run '{run_id}'")

    return [PeakResult(**dict(r)) for r in rows]


@app.post("/lims/sync", response_model=LIMSSyncResponse, tags=["integration"])
async def sync_lims():
    """
    Pull the latest sample manifest from the LIMS API and back-fill
    missing metadata in lcms_runs (project, method, operator).
    """
    errors: List[str] = []
    synced = 0

    try:
        async with httpx.AsyncClient(timeout=config.lims.timeout_seconds) as client:
            resp = await client.get(
                f"{config.lims.base_url}/samples",
                headers={"Authorization": f"Bearer {config.lims.api_key}"},
                params={"status": "active", "limit": 500},
            )
            resp.raise_for_status()
            samples = resp.json().get("data", [])
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail=f"LIMS API error: {exc}")

    conn = psycopg2.connect(config.database.dsn)
    with conn:
        with conn.cursor() as cur:
            for sample in samples:
                try:
                    cur.execute(
                        """
                        UPDATE lcms_runs SET
                            project_code = COALESCE(NULLIF(project_code,''), %s),
                            method_name  = COALESCE(NULLIF(method_name,''), %s),
                            operator     = COALESCE(NULLIF(operator,''), %s)
                        WHERE sample_id = %s
                        """,
                        (
                            sample.get("project_code", ""),
                            sample.get("method_name", ""),
                            sample.get("operator", ""),
                            sample.get("sample_id"),
                        ),
                    )
                    synced += cur.rowcount
                except psycopg2.Error as exc:
                    errors.append(f"sample {sample.get('sample_id')}: {exc}")
    conn.close()

    return LIMSSyncResponse(synced_samples=synced, errors=errors)


@app.post("/sdms/register", tags=["integration"])
async def register_sdms(request: SDMSRegisterRequest, conn=Depends(get_db)):
    """
    Register a completed LC-MS run with the Scientific Data Management System (SDMS).
    Sends run metadata and Parquet S3 links so SDMS can index the data.
    """
    with conn.cursor() as cur:
        cur.execute("SELECT * FROM lcms_runs WHERE run_id = %s", (request.run_id,))
        row = cur.fetchone()

    if not row:
        raise HTTPException(status_code=404, detail=f"Run '{request.run_id}' not found")

    payload = {
        "run_id": request.run_id,
        "study_id": request.study_id,
        "assay_type": request.assay_type,
        "metadata": dict(row),
        "registered_at": datetime.utcnow().isoformat(),
    }

    try:
        async with httpx.AsyncClient(timeout=config.sdms.timeout_seconds) as client:
            resp = await client.post(
                f"{config.sdms.base_url}/datasets",
                headers={"Authorization": f"Bearer {config.sdms.api_key}"},
                json=payload,
            )
            resp.raise_for_status()
            return {"status": "registered", "sdms_id": resp.json().get("id")}
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail=f"SDMS API error: {exc}")
