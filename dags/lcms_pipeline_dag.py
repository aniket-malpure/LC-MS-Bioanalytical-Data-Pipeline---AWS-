"""
lcms_pipeline_dag.py — Apache Airflow DAG for the LC-MS Bioanalytical Data Pipeline.

Schedule: Every 30 minutes (instruments upload data continuously during working hours).

DAG topology:
  discover_files
       ↓
  validate_files
       ↓
  ingest_to_s3           (parallel per batch)
       ↓
  parse_and_transform
       ↓
  load_to_postgres
       ↓
  sync_lims_metadata
       ↓
  notify_on_failure      (on_failure_callback only)
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta
from typing import Any, Dict, List

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.utils.email import send_email

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# DAG default arguments
# ---------------------------------------------------------------------------

DEFAULT_ARGS: Dict[str, Any] = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email": ["lcms-alerts@regeneron.com"],
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=2),
}

WATCH_DIR = Variable.get("LCMS_WATCH_DIR", default_var="/mnt/instrument-output")
BATCH_SIZE = int(Variable.get("LCMS_BATCH_SIZE", default_var="10"))


# ---------------------------------------------------------------------------
# Task functions
# ---------------------------------------------------------------------------

@task(task_id="discover_files")
def discover_files(**context) -> List[str]:
    """Scan the instrument output directory for unprocessed LC-MS files."""
    import sys
    sys.path.insert(0, "/opt/airflow/src")
    from pipeline import FileDiscoverer

    discoverer = FileDiscoverer()
    files = discoverer.discover_local(WATCH_DIR)

    if not files:
        logger.info("No new files found in %s", WATCH_DIR)
        return []

    logger.info("Discovered %d files for processing", len(files))
    # Push to XCom for downstream tasks
    context["ti"].xcom_push(key="discovered_files", value=files)
    return files


@task(task_id="validate_files")
def validate_files(**context) -> Dict[str, List[str]]:
    """Run LCMSValidator on all discovered files; split into valid / invalid."""
    import sys
    sys.path.insert(0, "/opt/airflow/src")
    from validator import validate_batch

    files: List[str] = context["ti"].xcom_pull(
        task_ids="discover_files", key="discovered_files"
    ) or []

    if not files:
        return {"valid": [], "invalid": []}

    passed, failed = validate_batch(files)
    valid_paths = [r.file_path for r in passed]
    invalid_paths = [r.file_path for r in failed]

    logger.info("Validation: %d valid, %d invalid", len(valid_paths), len(invalid_paths))

    if invalid_paths:
        logger.warning("Invalid files will be skipped: %s", invalid_paths)

    return {"valid": valid_paths, "invalid": invalid_paths}


@task(task_id="ingest_to_s3")
def ingest_to_s3(**context) -> Dict[str, Any]:
    """Ingest validated files to AWS S3 raw bucket with metadata tagging."""
    import sys
    sys.path.insert(0, "/opt/airflow/src")
    from ingestor import LCMSIngestor

    validation_result: Dict = context["ti"].xcom_pull(
        task_ids="validate_files"
    ) or {"valid": []}

    valid_files = validation_result.get("valid", [])
    if not valid_files:
        return {"ingested": 0, "failed": 0}

    ingestor = LCMSIngestor()
    # Minimal metadata here; LIMS sync will back-fill full metadata
    pairs = [(fp, {"sample_id": fp.split("/")[-1].split(".")[0]}) for fp in valid_files]
    succeeded, failed = ingestor.ingest_batch(pairs)

    return {
        "ingested": len(succeeded),
        "failed": len(failed),
        "failed_files": [r.source_path for r in failed],
    }


@task(task_id="parse_and_transform")
def parse_and_transform(**context) -> int:
    """Parse raw files and apply analytical transformations."""
    import sys
    sys.path.insert(0, "/opt/airflow/src")
    from pipeline import LCMSParser, LCMSTransformer

    validation_result: Dict = context["ti"].xcom_pull(task_ids="validate_files") or {}
    valid_files = validation_result.get("valid", [])

    if not valid_files:
        return 0

    parser = LCMSParser()
    transformer = LCMSTransformer()
    processed = 0

    for fp in valid_files:
        try:
            run_data = parser.parse(fp, metadata={"sample_id": fp.split("/")[-1]})
            transformer.transform(run_data)
            processed += 1
        except Exception as exc:
            logger.error("Parse/transform failed for %s: %s", fp, exc)

    logger.info("Parse and transform complete: %d files", processed)
    return processed


@task(task_id="load_to_postgres")
def load_to_postgres(**context) -> int:
    """Load transformed Parquet data into PostgreSQL lcms_runs + lcms_peaks tables."""
    import sys
    sys.path.insert(0, "/opt/airflow/src")
    from pipeline import LCMSPipeline

    validation_result: Dict = context["ti"].xcom_pull(task_ids="validate_files") or {}
    valid_files = validation_result.get("valid", [])

    if not valid_files:
        return 0

    pipeline = LCMSPipeline()
    pairs = [(fp, {}) for fp in valid_files]
    summary = pipeline.run(pairs)

    logger.info("Load complete: %s", json.dumps(summary))
    return summary.get("succeeded", 0)


@task(task_id="sync_lims_metadata")
def sync_lims_metadata(**context) -> int:
    """Call the LIMS API to back-fill project/method/operator metadata on runs."""
    import sys
    import asyncio
    sys.path.insert(0, "/opt/airflow/src")

    import httpx
    import psycopg2
    from config import config

    async def _sync():
        synced = 0
        async with httpx.AsyncClient(timeout=config.lims.timeout_seconds) as client:
            try:
                resp = await client.get(
                    f"{config.lims.base_url}/samples",
                    headers={"Authorization": f"Bearer {config.lims.api_key}"},
                    params={"status": "active", "limit": 500},
                )
                resp.raise_for_status()
                samples = resp.json().get("data", [])
            except httpx.HTTPError as exc:
                logger.error("LIMS sync failed: %s", exc)
                return 0

        conn = psycopg2.connect(config.database.dsn)
        with conn:
            with conn.cursor() as cur:
                for s in samples:
                    cur.execute(
                        "UPDATE lcms_runs SET "
                        "project_code = COALESCE(NULLIF(project_code,''), %s) "
                        "WHERE sample_id = %s",
                        (s.get("project_code", ""), s.get("sample_id")),
                    )
                    synced += cur.rowcount
        conn.close()
        return synced

    return asyncio.run(_sync())


def on_failure_callback(context: Dict[str, Any]):
    """Send alert email when any task fails."""
    task_id = context.get("task_instance_key_str", "unknown_task")
    exception = context.get("exception", "No exception info")
    execution_date = context.get("execution_date", "")

    send_email(
        to="lcms-alerts@regeneron.com",
        subject=f"[LC-MS Pipeline] Task failed: {task_id}",
        html_content=(
            f"<b>Task:</b> {task_id}<br>"
            f"<b>Execution date:</b> {execution_date}<br>"
            f"<b>Exception:</b> {exception}<br>"
        ),
    )


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------

with DAG(
    dag_id="lcms_bioanalytical_pipeline",
    default_args={**DEFAULT_ARGS, "on_failure_callback": on_failure_callback},
    description="End-to-end LC-MS instrument data pipeline: discover → validate → ingest → parse → load → sync",
    schedule_interval="*/30 * * * *",  # Every 30 minutes
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["lcms", "data-engineering", "abms", "dea"],
) as dag:

    t_discover = discover_files()
    t_validate = validate_files()
    t_ingest = ingest_to_s3()
    t_parse = parse_and_transform()
    t_load = load_to_postgres()
    t_lims = sync_lims_metadata()

    t_discover >> t_validate >> t_ingest >> t_parse >> t_load >> t_lims
