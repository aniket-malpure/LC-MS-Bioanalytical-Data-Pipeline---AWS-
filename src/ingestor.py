"""
ingestor.py — Ingests raw LC-MS instrument files into AWS S3 with structured
metadata tagging, content-addressed deduplication, and retry logic.

S3 key layout:
  raw/    {project}/{instrument}/{YYYY/MM/DD}/{sample_id}/{filename}
  archive/{project}/{instrument}/{YYYY/MM/DD}/{sample_id}/{filename}
"""

import hashlib
import json
import logging
import time
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import boto3
from botocore.exceptions import ClientError, EndpointResolutionError

from config import config
from validator import LCMSValidator, ValidationResult

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Data models
# ---------------------------------------------------------------------------

@dataclass
class IngestionRecord:
    """Tracks what happened to one file during ingestion."""
    source_path: str
    s3_key: str
    s3_bucket: str
    file_size_bytes: int
    sha256_checksum: str
    metadata: Dict[str, Any]
    ingested_at: str
    status: str          # "success" | "skipped_duplicate" | "failed"
    error_message: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


# ---------------------------------------------------------------------------
# S3 key builder
# ---------------------------------------------------------------------------

class S3KeyBuilder:
    """Constructs deterministic S3 keys from file metadata."""

    @staticmethod
    def raw_key(metadata: Dict[str, Any], filename: str) -> str:
        acq_date = metadata.get("acquisition_date", datetime.utcnow().isoformat())
        try:
            dt = datetime.fromisoformat(str(acq_date))
        except ValueError:
            dt = datetime.utcnow()

        project = metadata.get("project_code", "UNKNOWN").replace(" ", "_")
        instrument = metadata.get("instrument_id", "UNKNOWN").replace(" ", "_")
        sample = metadata.get("sample_id", "UNKNOWN").replace(" ", "_")

        return (
            f"raw/{project}/{instrument}/"
            f"{dt.year:04d}/{dt.month:02d}/{dt.day:02d}/"
            f"{sample}/{filename}"
        )

    @staticmethod
    def archive_key(raw_key: str) -> str:
        return raw_key.replace("raw/", "archive/", 1)


# ---------------------------------------------------------------------------
# Checksum utility
# ---------------------------------------------------------------------------

def compute_sha256(file_path: str, chunk_size: int = 65536) -> str:
    """Stream-hash a file to avoid loading large LC-MS files fully into memory."""
    h = hashlib.sha256()
    with open(file_path, "rb") as fh:
        while chunk := fh.read(chunk_size):
            h.update(chunk)
    return h.hexdigest()


# ---------------------------------------------------------------------------
# S3 client wrapper
# ---------------------------------------------------------------------------

class S3Client:
    """Thin wrapper around boto3 S3 with retry and deduplication support."""

    def __init__(self):
        self._client = boto3.client(
            "s3",
            region_name=config.aws.region,
            aws_access_key_id=config.aws.access_key or None,
            aws_secret_access_key=config.aws.secret_key or None,
        )

    def object_exists(self, bucket: str, key: str) -> bool:
        try:
            self._client.head_object(Bucket=bucket, Key=key)
            return True
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "404":
                return False
            raise

    def upload_file(
        self,
        local_path: str,
        bucket: str,
        key: str,
        extra_args: Optional[Dict[str, Any]] = None,
    ) -> None:
        self._client.upload_file(
            local_path,
            bucket,
            key,
            ExtraArgs=extra_args or {},
        )

    def put_metadata_sidecar(
        self, bucket: str, base_key: str, metadata: Dict[str, Any]
    ) -> None:
        """Store a companion JSON sidecar next to the raw file."""
        sidecar_key = base_key + ".metadata.json"
        self._client.put_object(
            Bucket=bucket,
            Key=sidecar_key,
            Body=json.dumps(metadata, indent=2, default=str).encode("utf-8"),
            ContentType="application/json",
        )
        logger.debug("Sidecar written to s3://%s/%s", bucket, sidecar_key)

    def copy_to_archive(self, src_bucket: str, src_key: str, dst_key: str) -> None:
        self._client.copy_object(
            CopySource={"Bucket": src_bucket, "Key": src_key},
            Bucket=config.aws.archive_bucket,
            Key=dst_key,
        )


# ---------------------------------------------------------------------------
# Ingestor
# ---------------------------------------------------------------------------

class LCMSIngestor:
    """
    Orchestrates end-to-end ingestion of validated LC-MS files into AWS S3.

    Flow per file:
      1. Validate (delegate to LCMSValidator)
      2. Compute SHA-256 checksum
      3. Check for duplicate in S3 (content-addressed deduplication)
      4. Upload raw file with S3 object metadata tags
      5. Write JSON sidecar with full metadata
      6. Copy to archive bucket
      7. Return IngestionRecord
    """

    def __init__(self):
        self.s3 = S3Client()
        self.validator = LCMSValidator()
        self.key_builder = S3KeyBuilder()

    # ------------------------------------------------------------------ #
    # Public interface
    # ------------------------------------------------------------------ #

    def ingest_file(
        self,
        file_path: str,
        metadata: Dict[str, Any],
        skip_validation: bool = False,
    ) -> IngestionRecord:
        """Ingest a single LC-MS file. Returns an IngestionRecord."""
        logger.info("Ingesting file: %s", file_path)
        path = Path(file_path)

        # 1. Validate
        if not skip_validation:
            val_result = self.validator.validate(file_path, metadata=metadata)
            if not val_result.is_valid:
                return self._failed_record(
                    file_path,
                    metadata,
                    f"Validation failed: {[e.message for e in val_result.errors]}",
                )

        # 2. Checksum
        checksum = compute_sha256(file_path)
        s3_key = self.key_builder.raw_key(metadata, path.name)

        # 3. Deduplication
        if self._is_duplicate(config.aws.raw_bucket, s3_key, checksum):
            logger.info("Duplicate detected, skipping upload: %s", s3_key)
            return IngestionRecord(
                source_path=file_path,
                s3_key=s3_key,
                s3_bucket=config.aws.raw_bucket,
                file_size_bytes=path.stat().st_size,
                sha256_checksum=checksum,
                metadata=metadata,
                ingested_at=datetime.utcnow().isoformat(),
                status="skipped_duplicate",
            )

        # 4. Upload with retry
        enriched_metadata = {**metadata, "sha256": checksum, "source_path": file_path}
        s3_tags = self._build_s3_tags(enriched_metadata)

        success = self._upload_with_retry(file_path, config.aws.raw_bucket, s3_key, s3_tags)
        if not success:
            return self._failed_record(
                file_path, metadata, f"Upload failed after {config.pipeline.retry_attempts} attempts"
            )

        # 5. Sidecar
        self.s3.put_metadata_sidecar(config.aws.raw_bucket, s3_key, enriched_metadata)

        # 6. Archive copy
        archive_key = self.key_builder.archive_key(s3_key)
        try:
            self.s3.copy_to_archive(config.aws.raw_bucket, s3_key, archive_key)
            logger.info("Archived to s3://%s/%s", config.aws.archive_bucket, archive_key)
        except ClientError as exc:
            logger.warning("Archive copy failed (non-fatal): %s", exc)

        record = IngestionRecord(
            source_path=file_path,
            s3_key=s3_key,
            s3_bucket=config.aws.raw_bucket,
            file_size_bytes=path.stat().st_size,
            sha256_checksum=checksum,
            metadata=enriched_metadata,
            ingested_at=datetime.utcnow().isoformat(),
            status="success",
        )
        logger.info("Ingestion successful: s3://%s/%s", config.aws.raw_bucket, s3_key)
        return record

    def ingest_batch(
        self,
        file_metadata_pairs: List[Tuple[str, Dict[str, Any]]],
    ) -> Tuple[List[IngestionRecord], List[IngestionRecord]]:
        """
        Ingest a batch of (file_path, metadata) pairs.
        Returns (succeeded, failed).
        """
        succeeded, failed = [], []
        total = len(file_metadata_pairs)
        logger.info("Starting batch ingestion of %d files", total)

        for idx, (fp, meta) in enumerate(file_metadata_pairs, 1):
            logger.info("Processing %d/%d: %s", idx, total, fp)
            record = self.ingest_file(fp, meta)
            (succeeded if record.status != "failed" else failed).append(record)

        logger.info(
            "Batch complete: %d succeeded, %d failed",
            len(succeeded), len(failed)
        )
        return succeeded, failed

    # ------------------------------------------------------------------ #
    # Private helpers
    # ------------------------------------------------------------------ #

    def _is_duplicate(self, bucket: str, key: str, checksum: str) -> bool:
        """Check if an object with matching key and checksum already exists."""
        if not self.s3.object_exists(bucket, key):
            return False
        try:
            head = boto3.client("s3").head_object(Bucket=bucket, Key=key)
            existing_checksum = head.get("Metadata", {}).get("sha256", "")
            return existing_checksum == checksum
        except ClientError:
            return False

    def _build_s3_tags(self, metadata: Dict[str, Any]) -> Dict[str, str]:
        """Build S3 object metadata tags from ingestion metadata."""
        safe = {}
        for key in ["sample_id", "instrument_id", "project_code", "operator", "sha256"]:
            val = metadata.get(key, "")
            if val:
                safe[key] = str(val)[:256]  # S3 metadata value limit
        return safe

    def _upload_with_retry(
        self,
        file_path: str,
        bucket: str,
        key: str,
        metadata_tags: Dict[str, str],
    ) -> bool:
        for attempt in range(1, config.pipeline.retry_attempts + 1):
            try:
                self.s3.upload_file(
                    file_path, bucket, key,
                    extra_args={"Metadata": metadata_tags}
                )
                return True
            except (ClientError, EndpointResolutionError, OSError) as exc:
                logger.warning("Upload attempt %d failed: %s", attempt, exc)
                if attempt < config.pipeline.retry_attempts:
                    time.sleep(config.pipeline.retry_delay_seconds * attempt)
        return False

    @staticmethod
    def _failed_record(
        file_path: str,
        metadata: Dict[str, Any],
        error_message: str,
    ) -> IngestionRecord:
        return IngestionRecord(
            source_path=file_path,
            s3_key="",
            s3_bucket="",
            file_size_bytes=0,
            sha256_checksum="",
            metadata=metadata,
            ingested_at=datetime.utcnow().isoformat(),
            status="failed",
            error_message=error_message,
        )
