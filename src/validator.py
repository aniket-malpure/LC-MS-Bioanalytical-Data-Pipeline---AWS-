"""
validator.py — Data validation, schema enforcement, and error-handling for
LC-MS instrument files before ingestion into the AWS data lake.

Validates:
 - File format and size constraints
 - Metadata completeness (sample ID, instrument, acquisition date)
 - Chromatogram data integrity (retention time monotonicity, intensity bounds)
 - Mass spectrum data integrity (m/z range, peak consistency)
"""

import logging
import os
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd

from config import config

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Result containers
# ---------------------------------------------------------------------------

@dataclass
class ValidationError:
    field: str
    message: str
    severity: str  # "critical" | "warning"


@dataclass
class ValidationResult:
    is_valid: bool
    file_path: str
    errors: List[ValidationError] = field(default_factory=list)
    warnings: List[ValidationError] = field(default_factory=list)
    metadata: Dict[str, Any] = field(default_factory=dict)
    validated_at: datetime = field(default_factory=datetime.utcnow)

    def add_error(self, field: str, message: str, severity: str = "critical"):
        entry = ValidationError(field=field, message=message, severity=severity)
        if severity == "critical":
            self.errors.append(entry)
            self.is_valid = False
        else:
            self.warnings.append(entry)

    def summary(self) -> Dict[str, Any]:
        return {
            "file": self.file_path,
            "valid": self.is_valid,
            "error_count": len(self.errors),
            "warning_count": len(self.warnings),
            "errors": [{"field": e.field, "message": e.message} for e in self.errors],
            "warnings": [{"field": w.field, "message": w.message} for w in self.warnings],
            "validated_at": self.validated_at.isoformat(),
        }


# ---------------------------------------------------------------------------
# File-level validators
# ---------------------------------------------------------------------------

class FileValidator:
    """Validates raw file properties before parsing."""

    REQUIRED_METADATA_KEYS = [
        "sample_id", "instrument_id", "acquisition_date",
        "operator", "project_code", "method_name"
    ]

    def validate_file(self, file_path: str) -> ValidationResult:
        result = ValidationResult(is_valid=True, file_path=file_path)
        path = Path(file_path)

        self._check_existence(path, result)
        if not result.is_valid:
            return result  # No point continuing if file doesn't exist

        self._check_format(path, result)
        self._check_size(path, result)
        return result

    def _check_existence(self, path: Path, result: ValidationResult):
        if not path.exists():
            result.add_error("file", f"File not found: {path}", "critical")

    def _check_format(self, path: Path, result: ValidationResult):
        suffix = path.suffix.lower()
        if suffix not in config.pipeline.supported_formats:
            result.add_error(
                "format",
                f"Unsupported file format '{suffix}'. "
                f"Supported: {config.pipeline.supported_formats}",
                "critical"
            )

    def _check_size(self, path: Path, result: ValidationResult):
        size_mb = path.stat().st_size / (1024 * 1024)
        max_mb = config.pipeline.max_file_size_mb
        if size_mb > max_mb:
            result.add_error(
                "size",
                f"File size {size_mb:.1f} MB exceeds limit of {max_mb} MB",
                "critical"
            )
        elif size_mb < 0.001:
            result.add_error("size", "File appears empty (< 1 KB)", "critical")


# ---------------------------------------------------------------------------
# Metadata validators
# ---------------------------------------------------------------------------

class MetadataValidator:
    """Validates instrument-run metadata extracted from file headers or sidecars."""

    def validate(self, metadata: Dict[str, Any], result: ValidationResult) -> ValidationResult:
        self._check_required_keys(metadata, result)
        self._check_instrument_id(metadata, result)
        self._check_acquisition_date(metadata, result)
        self._check_sample_id(metadata, result)
        result.metadata.update(metadata)
        return result

    def _check_required_keys(self, metadata: Dict[str, Any], result: ValidationResult):
        for key in FileValidator.REQUIRED_METADATA_KEYS:
            if key not in metadata or not metadata[key]:
                result.add_error(
                    f"metadata.{key}",
                    f"Required metadata field '{key}' is missing or empty",
                    "critical"
                )

    def _check_instrument_id(self, metadata: Dict[str, Any], result: ValidationResult):
        instrument = metadata.get("instrument_id", "")
        if instrument and instrument not in config.pipeline.supported_instruments:
            result.add_error(
                "metadata.instrument_id",
                f"Instrument '{instrument}' not in supported list: "
                f"{config.pipeline.supported_instruments}",
                "warning"
            )

    def _check_acquisition_date(self, metadata: Dict[str, Any], result: ValidationResult):
        date_str = metadata.get("acquisition_date", "")
        if date_str:
            try:
                acq_date = datetime.fromisoformat(str(date_str))
                if acq_date > datetime.utcnow():
                    result.add_error(
                        "metadata.acquisition_date",
                        f"Acquisition date {date_str} is in the future",
                        "critical"
                    )
            except ValueError:
                result.add_error(
                    "metadata.acquisition_date",
                    f"Cannot parse acquisition_date '{date_str}' as ISO datetime",
                    "critical"
                )

    def _check_sample_id(self, metadata: Dict[str, Any], result: ValidationResult):
        sample_id = str(metadata.get("sample_id", ""))
        # Sample IDs must follow: PROJECT-SAMPLETYPE-NNN (e.g., AB001-QC-042)
        import re
        pattern = r"^[A-Z]{2,6}-[A-Z]{2,10}-\d{3,6}$"
        if sample_id and not re.match(pattern, sample_id):
            result.add_error(
                "metadata.sample_id",
                f"sample_id '{sample_id}' does not match expected pattern "
                f"PROJECT-SAMPLETYPE-NNN (e.g., AB001-QC-042)",
                "warning"
            )


# ---------------------------------------------------------------------------
# Chromatogram validators
# ---------------------------------------------------------------------------

class ChromatogramValidator:
    """Validates TIC / XIC chromatogram data integrity."""

    MIN_DATA_POINTS = 100
    MAX_INTENSITY = 1e12
    RT_TOLERANCE_MINUTES = 0.01  # Minimum step between retention times

    def validate(self, chrom_df: pd.DataFrame, result: ValidationResult) -> ValidationResult:
        if chrom_df is None or chrom_df.empty:
            result.add_error("chromatogram", "Chromatogram DataFrame is empty", "critical")
            return result

        self._check_required_columns(chrom_df, result)
        if result.is_valid:
            self._check_data_points(chrom_df, result)
            self._check_retention_time_monotonicity(chrom_df, result)
            self._check_intensity_bounds(chrom_df, result)
            self._check_negative_intensities(chrom_df, result)
        return result

    def _check_required_columns(self, df: pd.DataFrame, result: ValidationResult):
        required = {"retention_time_min", "intensity", "channel"}
        missing = required - set(df.columns)
        if missing:
            result.add_error(
                "chromatogram.columns",
                f"Missing required columns: {missing}",
                "critical"
            )

    def _check_data_points(self, df: pd.DataFrame, result: ValidationResult):
        if len(df) < self.MIN_DATA_POINTS:
            result.add_error(
                "chromatogram.data_points",
                f"Only {len(df)} data points; minimum expected is {self.MIN_DATA_POINTS}",
                "warning"
            )

    def _check_retention_time_monotonicity(self, df: pd.DataFrame, result: ValidationResult):
        rt = df["retention_time_min"].values
        diffs = rt[1:] - rt[:-1]
        non_monotonic = (diffs < self.RT_TOLERANCE_MINUTES).sum()
        if non_monotonic > 0:
            result.add_error(
                "chromatogram.retention_time",
                f"{non_monotonic} retention time steps are non-monotonic or too small "
                f"(< {self.RT_TOLERANCE_MINUTES} min). Check instrument clock drift.",
                "critical"
            )

    def _check_intensity_bounds(self, df: pd.DataFrame, result: ValidationResult):
        max_intensity = df["intensity"].max()
        if max_intensity > self.MAX_INTENSITY:
            result.add_error(
                "chromatogram.intensity",
                f"Max intensity {max_intensity:.2e} exceeds detector saturation threshold "
                f"{self.MAX_INTENSITY:.2e}. Sample dilution may be required.",
                "warning"
            )

    def _check_negative_intensities(self, df: pd.DataFrame, result: ValidationResult):
        neg_count = (df["intensity"] < 0).sum()
        if neg_count > 0:
            result.add_error(
                "chromatogram.intensity",
                f"{neg_count} data points have negative intensity values. "
                "Possible baseline subtraction error.",
                "critical"
            )


# ---------------------------------------------------------------------------
# Mass Spectrum validators
# ---------------------------------------------------------------------------

class MassSpectrumValidator:
    """Validates MS1 / MS2 spectrum data integrity."""

    MZ_MIN = 50.0
    MZ_MAX = 4000.0

    def validate(self, spectrum_df: pd.DataFrame, result: ValidationResult) -> ValidationResult:
        if spectrum_df is None or spectrum_df.empty:
            result.add_error("spectrum", "Spectrum DataFrame is empty", "critical")
            return result

        self._check_required_columns(spectrum_df, result)
        if result.is_valid:
            self._check_mz_range(spectrum_df, result)
            self._check_mz_uniqueness(spectrum_df, result)
        return result

    def _check_required_columns(self, df: pd.DataFrame, result: ValidationResult):
        required = {"mz", "intensity", "scan_number", "ms_level"}
        missing = required - set(df.columns)
        if missing:
            result.add_error(
                "spectrum.columns",
                f"Missing required spectrum columns: {missing}",
                "critical"
            )

    def _check_mz_range(self, df: pd.DataFrame, result: ValidationResult):
        out_of_range = df[(df["mz"] < self.MZ_MIN) | (df["mz"] > self.MZ_MAX)]
        if not out_of_range.empty:
            result.add_error(
                "spectrum.mz_range",
                f"{len(out_of_range)} ions outside valid m/z range "
                f"[{self.MZ_MIN}, {self.MZ_MAX}]",
                "warning"
            )

    def _check_mz_uniqueness(self, df: pd.DataFrame, result: ValidationResult):
        dupes = df.duplicated(subset=["mz", "scan_number"]).sum()
        if dupes > 0:
            result.add_error(
                "spectrum.mz_uniqueness",
                f"{dupes} duplicate (mz, scan_number) pairs detected. "
                "Possible data export error from instrument software.",
                "critical"
            )


# ---------------------------------------------------------------------------
# Orchestrator
# ---------------------------------------------------------------------------

class LCMSValidator:
    """
    Top-level orchestrator that runs all validators in sequence and returns
    a consolidated ValidationResult.
    """

    def __init__(self):
        self.file_validator = FileValidator()
        self.metadata_validator = MetadataValidator()
        self.chrom_validator = ChromatogramValidator()
        self.spectrum_validator = MassSpectrumValidator()

    def validate(
        self,
        file_path: str,
        metadata: Optional[Dict[str, Any]] = None,
        chrom_df: Optional[pd.DataFrame] = None,
        spectrum_df: Optional[pd.DataFrame] = None,
    ) -> ValidationResult:
        logger.info("Starting validation for: %s", file_path)

        # 1. File-level checks
        result = self.file_validator.validate_file(file_path)
        if not result.is_valid:
            logger.warning("File validation failed for %s: %s", file_path, result.errors)
            return result

        # 2. Metadata checks
        if metadata:
            self.metadata_validator.validate(metadata, result)

        # 3. Chromatogram checks
        if chrom_df is not None:
            self.chrom_validator.validate(chrom_df, result)

        # 4. Spectrum checks
        if spectrum_df is not None:
            self.spectrum_validator.validate(spectrum_df, result)

        log_fn = logger.info if result.is_valid else logger.error
        log_fn(
            "Validation complete for %s — valid=%s errors=%d warnings=%d",
            file_path, result.is_valid, len(result.errors), len(result.warnings)
        )
        return result


def validate_batch(
    file_paths: List[str],
    metadata_list: Optional[List[Dict[str, Any]]] = None,
) -> Tuple[List[ValidationResult], List[ValidationResult]]:
    """
    Validate a batch of LC-MS files.
    Returns (passed, failed) lists of ValidationResult.
    """
    validator = LCMSValidator()
    passed, failed = [], []

    for i, fp in enumerate(file_paths):
        meta = metadata_list[i] if metadata_list and i < len(metadata_list) else None
        result = validator.validate(fp, metadata=meta)
        (passed if result.is_valid else failed).append(result)

    logger.info(
        "Batch validation complete: %d passed, %d failed out of %d total",
        len(passed), len(failed), len(file_paths)
    )
    return passed, failed
