"""
pipeline.py — Main ETL pipeline orchestrator for LC-MS Bioanalytical Data Pipeline.

Stages:
  1. EXTRACT  — Discover new files from instrument watch directories / S3 raw prefix
  2. VALIDATE — Run LCMSValidator on each file
  3. PARSE    — Parse raw instrument files into structured DataFrames
  4. TRANSFORM— Normalize, enrich, and apply QC flags
  5. LOAD     — Write Parquet to S3 processed bucket + upsert PostgreSQL tables
  6. AUDIT    — Record pipeline run metrics and lineage in audit log table
"""

import json
import logging
import os
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import boto3
import pandas as pd
import psycopg2
import psycopg2.extras
from botocore.exceptions import ClientError

from config import config
from ingestor import LCMSIngestor, IngestionRecord
from validator import LCMSValidator, ValidationResult

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Parsed data container
# ---------------------------------------------------------------------------

@dataclass
class LCMSRunData:
    """Holds all structured data extracted from one LC-MS instrument run."""
    run_id: str
    sample_id: str
    instrument_id: str
    project_code: str
    acquisition_date: str
    method_name: str
    operator: str
    chromatogram: Optional[pd.DataFrame] = None   # TIC / channel XICs
    spectrum: Optional[pd.DataFrame] = None       # MS1 / MS2 scan data
    peak_table: Optional[pd.DataFrame] = None     # Integrated peak results
    metadata: Dict[str, Any] = field(default_factory=dict)


# ---------------------------------------------------------------------------
# Stage 1: File Discovery
# ---------------------------------------------------------------------------

class FileDiscoverer:
    """
    Discovers new LC-MS files that have not yet been processed.
    Supports both local watch directories and S3 raw prefix scanning.
    """

    def __init__(self):
        self.s3_client = boto3.client("s3", region_name=config.aws.region)
        self._processed_registry: set = set()

    def discover_local(self, watch_dir: str) -> List[str]:
        """Return paths of unprocessed files in a local instrument output directory."""
        found = []
        for ext in config.pipeline.supported_formats:
            for path in Path(watch_dir).rglob(f"*{ext}"):
                if str(path) not in self._processed_registry:
                    found.append(str(path))
        logger.info("Discovered %d new files in %s", len(found), watch_dir)
        return found

    def discover_s3(self, prefix: str = "raw/") -> List[str]:
        """
        List S3 keys in the raw bucket that don't yet have a corresponding
        processed Parquet in the processed bucket.
        """
        raw_keys, processed_keys = set(), set()

        paginator = self.s3_client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=config.aws.raw_bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                if any(key.endswith(ext) for ext in config.pipeline.supported_formats):
                    raw_keys.add(key)

        for page in paginator.paginate(
            Bucket=config.aws.processed_bucket, Prefix="processed/"
        ):
            for obj in page.get("Contents", []):
                # Strip the "processed/" prefix and ".parquet" suffix to get original key
                processed_keys.add(obj["Key"].replace("processed/", "raw/").replace(".parquet", ""))

        new_keys = raw_keys - processed_keys
        logger.info("Discovered %d unprocessed S3 objects", len(new_keys))
        return list(new_keys)

    def mark_processed(self, file_path: str):
        self._processed_registry.add(file_path)


# ---------------------------------------------------------------------------
# Stage 2-3: Parsing  (stub parsers — extend per instrument vendor SDK)
# ---------------------------------------------------------------------------

class LCMSParser:
    """
    Parses raw instrument files into structured DataFrames.
    Real implementations would call vendor SDKs (e.g., pymsfilereader for
    Thermo .raw, multiplierz for Waters, or mzML via pyteomics).
    """

    def parse(self, file_path: str, metadata: Dict[str, Any]) -> LCMSRunData:
        ext = Path(file_path).suffix.lower()
        run_id = self._build_run_id(metadata)

        logger.info("Parsing %s (format: %s)", file_path, ext)

        if ext == ".csv":
            return self._parse_csv(file_path, run_id, metadata)
        elif ext in (".mzml", ".mzxml"):
            return self._parse_mzml(file_path, run_id, metadata)
        else:
            # Generic stub for binary vendor formats
            return self._parse_binary_stub(file_path, run_id, metadata)

    def _parse_csv(self, file_path: str, run_id: str, metadata: Dict[str, Any]) -> LCMSRunData:
        """Parse a CSV export from instrument data acquisition software."""
        df = pd.read_csv(file_path)
        df.columns = [c.strip().lower().replace(" ", "_") for c in df.columns]

        chrom_df, spectrum_df, peak_df = None, None, None

        if {"retention_time_min", "intensity", "channel"}.issubset(df.columns):
            chrom_df = df[["retention_time_min", "intensity", "channel"]].copy()

        if {"mz", "intensity", "scan_number", "ms_level"}.issubset(df.columns):
            spectrum_df = df[["mz", "intensity", "scan_number", "ms_level"]].copy()

        if {"compound_name", "area", "height", "rt_observed"}.issubset(df.columns):
            peak_df = df[["compound_name", "area", "height", "rt_observed"]].copy()

        return self._build_run_data(run_id, metadata, chrom_df, spectrum_df, peak_df)

    def _parse_mzml(self, file_path: str, run_id: str, metadata: Dict[str, Any]) -> LCMSRunData:
        """Parse open mzML/mzXML format using pyteomics (if installed)."""
        try:
            from pyteomics import mzml
            spectra = []
            with mzml.MzML(file_path) as reader:
                for spec in reader:
                    spectra.append({
                        "scan_number": spec.get("index", 0),
                        "ms_level": spec.get("ms level", 1),
                        "mz": spec["m/z array"].tolist(),
                        "intensity": spec["intensity array"].tolist(),
                        "rt_min": spec.get("scanList", {})
                                      .get("scan", [{}])[0]
                                      .get("scan start time", 0.0),
                    })
            # Explode list columns into rows
            rows = []
            for s in spectra:
                for mz, inten in zip(s["mz"], s["intensity"]):
                    rows.append({
                        "scan_number": s["scan_number"],
                        "ms_level": s["ms_level"],
                        "mz": mz,
                        "intensity": inten,
                    })
            spectrum_df = pd.DataFrame(rows) if rows else None
        except ImportError:
            logger.warning("pyteomics not installed; skipping mzML parse")
            spectrum_df = None

        return self._build_run_data(run_id, metadata, None, spectrum_df, None)

    def _parse_binary_stub(
        self, file_path: str, run_id: str, metadata: Dict[str, Any]
    ) -> LCMSRunData:
        """
        Stub for vendor-specific binary formats.
        Production: integrate vendor SDKs (Thermo MSFileReader, Waters MassLynx API, etc.)
        """
        logger.warning(
            "Binary parsing not yet implemented for %s; returning empty run data",
            Path(file_path).suffix
        )
        return self._build_run_data(run_id, metadata, None, None, None)

    @staticmethod
    def _build_run_id(metadata: Dict[str, Any]) -> str:
        ts = datetime.utcnow().strftime("%Y%m%dT%H%M%S")
        return f"{metadata.get('sample_id', 'UNK')}_{ts}"

    @staticmethod
    def _build_run_data(
        run_id: str,
        metadata: Dict[str, Any],
        chrom: Optional[pd.DataFrame],
        spectrum: Optional[pd.DataFrame],
        peaks: Optional[pd.DataFrame],
    ) -> LCMSRunData:
        return LCMSRunData(
            run_id=run_id,
            sample_id=metadata.get("sample_id", ""),
            instrument_id=metadata.get("instrument_id", ""),
            project_code=metadata.get("project_code", ""),
            acquisition_date=str(metadata.get("acquisition_date", "")),
            method_name=metadata.get("method_name", ""),
            operator=metadata.get("operator", ""),
            chromatogram=chrom,
            spectrum=spectrum,
            peak_table=peaks,
            metadata=metadata,
        )


# ---------------------------------------------------------------------------
# Stage 4: Transform
# ---------------------------------------------------------------------------

class LCMSTransformer:
    """Normalizes and enriches LC-MS DataFrames; applies analytical QC flags."""

    def transform(self, run: LCMSRunData) -> LCMSRunData:
        if run.chromatogram is not None:
            run.chromatogram = self._transform_chromatogram(run.chromatogram, run)

        if run.spectrum is not None:
            run.spectrum = self._transform_spectrum(run.spectrum, run)

        if run.peak_table is not None:
            run.peak_table = self._transform_peaks(run.peak_table, run)

        return run

    def _transform_chromatogram(self, df: pd.DataFrame, run: LCMSRunData) -> pd.DataFrame:
        df = df.copy()
        df["run_id"] = run.run_id
        df["sample_id"] = run.sample_id
        df["instrument_id"] = run.instrument_id
        df["project_code"] = run.project_code
        df["acquisition_date"] = run.acquisition_date
        # Normalize intensity to max for intra-run comparisons
        max_intensity = df["intensity"].max()
        df["intensity_normalized"] = df["intensity"] / max_intensity if max_intensity > 0 else 0.0
        df["processed_at"] = datetime.utcnow().isoformat()
        return df

    def _transform_spectrum(self, df: pd.DataFrame, run: LCMSRunData) -> pd.DataFrame:
        df = df.copy()
        df["run_id"] = run.run_id
        df["sample_id"] = run.sample_id
        df["project_code"] = run.project_code
        df["acquisition_date"] = run.acquisition_date
        # Flag high-intensity ions (potential adducts or contaminants)
        intensity_99th = df["intensity"].quantile(0.99)
        df["qc_flag_high_intensity"] = df["intensity"] > intensity_99th
        df["processed_at"] = datetime.utcnow().isoformat()
        return df

    def _transform_peaks(self, df: pd.DataFrame, run: LCMSRunData) -> pd.DataFrame:
        df = df.copy()
        df["run_id"] = run.run_id
        df["sample_id"] = run.sample_id
        df["project_code"] = run.project_code
        df["acquisition_date"] = run.acquisition_date
        # Signal-to-noise proxy: area / (area of lowest 10th percentile)
        p10 = df["area"].quantile(0.10)
        df["sn_ratio"] = df["area"] / p10 if p10 > 0 else 0.0
        df["processed_at"] = datetime.utcnow().isoformat()
        return df


# ---------------------------------------------------------------------------
# Stage 5: Load
# ---------------------------------------------------------------------------

class LCMSLoader:
    """Writes transformed data to S3 Parquet and upserts PostgreSQL tables."""

    def __init__(self):
        self.s3_client = boto3.client("s3", region_name=config.aws.region)

    def load(self, run: LCMSRunData):
        self._write_parquet_to_s3(run)
        self._upsert_postgres(run)

    def _write_parquet_to_s3(self, run: LCMSRunData):
        """Write each DataFrame as a Parquet file partitioned by project + date."""
        base_key = (
            f"processed/{run.project_code}/{run.acquisition_date[:10].replace('-', '/')}/"
            f"{run.run_id}"
        )
        frames = {
            "chromatogram": run.chromatogram,
            "spectrum": run.spectrum,
            "peak_table": run.peak_table,
        }
        for table_name, df in frames.items():
            if df is not None and not df.empty:
                key = f"{base_key}/{table_name}.parquet"
                parquet_buffer = df.to_parquet(index=False)
                self.s3_client.put_object(
                    Bucket=config.aws.processed_bucket,
                    Key=key,
                    Body=parquet_buffer,
                    ContentType="application/octet-stream",
                )
                logger.info("Written Parquet: s3://%s/%s", config.aws.processed_bucket, key)

    def _upsert_postgres(self, run: LCMSRunData):
        """Upsert run-level summary and peak table into PostgreSQL."""
        try:
            conn = psycopg2.connect(config.database.dsn)
            with conn:
                with conn.cursor() as cur:
                    # Upsert run header
                    cur.execute(
                        """
                        INSERT INTO lcms_runs (
                            run_id, sample_id, instrument_id, project_code,
                            acquisition_date, method_name, operator, processed_at
                        ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
                        ON CONFLICT (run_id) DO UPDATE SET
                            processed_at = EXCLUDED.processed_at
                        """,
                        (
                            run.run_id, run.sample_id, run.instrument_id,
                            run.project_code, run.acquisition_date,
                            run.method_name, run.operator,
                            datetime.utcnow(),
                        ),
                    )
                    # Bulk upsert peak table if present
                    if run.peak_table is not None and not run.peak_table.empty:
                        records = run.peak_table.to_dict("records")
                        psycopg2.extras.execute_values(
                            cur,
                            """
                            INSERT INTO lcms_peaks
                                (run_id, compound_name, area, height, rt_observed, sn_ratio, processed_at)
                            VALUES %s
                            ON CONFLICT (run_id, compound_name) DO UPDATE SET
                                area = EXCLUDED.area,
                                height = EXCLUDED.height,
                                sn_ratio = EXCLUDED.sn_ratio,
                                processed_at = EXCLUDED.processed_at
                            """,
                            [
                                (
                                    r["run_id"], r.get("compound_name"), r.get("area"),
                                    r.get("height"), r.get("rt_observed"),
                                    r.get("sn_ratio"), datetime.utcnow()
                                )
                                for r in records
                            ],
                        )
            conn.close()
            logger.info("PostgreSQL upsert complete for run %s", run.run_id)
        except psycopg2.Error as exc:
            logger.error("PostgreSQL upsert failed for run %s: %s", run.run_id, exc)
            raise


# ---------------------------------------------------------------------------
# Stage 6: Audit
# ---------------------------------------------------------------------------

class AuditLogger:
    """Persists pipeline run metrics and data lineage to an audit table."""

    def log(
        self,
        run_id: str,
        stage: str,
        status: str,
        message: str,
        extra: Optional[Dict[str, Any]] = None,
    ):
        logger.info("[AUDIT] run=%s stage=%s status=%s msg=%s", run_id, stage, status, message)
        try:
            conn = psycopg2.connect(config.database.dsn)
            with conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO pipeline_audit_log
                            (run_id, stage, status, message, extra, logged_at)
                        VALUES (%s, %s, %s, %s, %s, %s)
                        """,
                        (
                            run_id, stage, status, message,
                            json.dumps(extra or {}, default=str),
                            datetime.utcnow(),
                        ),
                    )
            conn.close()
        except psycopg2.Error as exc:
            logger.warning("Audit log write failed (non-fatal): %s", exc)


# ---------------------------------------------------------------------------
# Pipeline orchestrator
# ---------------------------------------------------------------------------

class LCMSPipeline:
    """
    Orchestrates all ETL stages for a list of (file_path, metadata) pairs.
    """

    def __init__(self):
        self.ingestor = LCMSIngestor()
        self.parser = LCMSParser()
        self.transformer = LCMSTransformer()
        self.loader = LCMSLoader()
        self.audit = AuditLogger()

    def run(self, file_metadata_pairs: List[Tuple[str, Dict[str, Any]]]) -> Dict[str, Any]:
        pipeline_start = time.time()
        succeeded, failed = [], []

        for file_path, metadata in file_metadata_pairs:
            run_id = f"{metadata.get('sample_id', 'UNK')}_{datetime.utcnow().strftime('%Y%m%dT%H%M%S')}"
            try:
                # Extract & Validate
                record = self.ingestor.ingest_file(file_path, metadata)
                if record.status == "failed":
                    raise RuntimeError(record.error_message)
                self.audit.log(run_id, "EXTRACT", "success", f"Ingested {file_path}")

                # Parse
                run_data = self.parser.parse(file_path, metadata)
                self.audit.log(run_id, "PARSE", "success", f"Parsed {file_path}")

                # Transform
                run_data = self.transformer.transform(run_data)
                self.audit.log(run_id, "TRANSFORM", "success", f"Transformed run {run_id}")

                # Load
                self.loader.load(run_data)
                self.audit.log(run_id, "LOAD", "success", f"Loaded run {run_id}")

                succeeded.append(run_id)

            except Exception as exc:
                logger.error("Pipeline failed for %s: %s", file_path, exc, exc_info=True)
                self.audit.log(run_id, "PIPELINE", "failed", str(exc))
                failed.append({"file": file_path, "error": str(exc)})

        elapsed = time.time() - pipeline_start
        summary = {
            "total": len(file_metadata_pairs),
            "succeeded": len(succeeded),
            "failed": len(failed),
            "elapsed_seconds": round(elapsed, 2),
            "failed_details": failed,
        }
        logger.info("Pipeline run complete: %s", json.dumps(summary))
        return summary


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    import argparse

    logging.basicConfig(
        level=getattr(logging, config.log_level),
        format="%(asctime)s %(levelname)s %(name)s — %(message)s",
    )

    parser = argparse.ArgumentParser(description="LC-MS Bioanalytical Data Pipeline")
    parser.add_argument("--watch-dir", help="Local directory to watch for new files")
    parser.add_argument("--s3-mode", action="store_true", help="Scan S3 raw prefix instead")
    args = parser.parse_args()

    pipeline = LCMSPipeline()
    discoverer = FileDiscoverer()

    if args.s3_mode:
        keys = discoverer.discover_s3()
        # For S3 mode, metadata must be fetched from sidecar files
        pairs = [(k, {}) for k in keys]
    elif args.watch_dir:
        files = discoverer.discover_local(args.watch_dir)
        # Minimal placeholder metadata — real deployment reads from LIMS API
        pairs = [(f, {"sample_id": Path(f).stem, "instrument_id": "unknown"}) for f in files]
    else:
        logger.error("Specify --watch-dir or --s3-mode")
        raise SystemExit(1)

    result = pipeline.run(pairs)
    print(json.dumps(result, indent=2))
