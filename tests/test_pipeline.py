"""
test_pipeline.py — Unit tests for the LC-MS Bioanalytical Data Pipeline.
"""

import os
import tempfile
from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

# ---------------------------------------------------------------------------
# Validator tests
# ---------------------------------------------------------------------------

class TestFileValidator:
    def test_valid_csv_file(self, tmp_path):
        from validator import FileValidator
        f = tmp_path / "run001.csv"
        f.write_text("retention_time_min,intensity,channel\n1.0,1000,TIC\n")
        v = FileValidator()
        result = v.validate_file(str(f))
        assert result.is_valid

    def test_missing_file(self, tmp_path):
        from validator import FileValidator
        v = FileValidator()
        result = v.validate_file(str(tmp_path / "nonexistent.csv"))
        assert not result.is_valid
        assert any(e.field == "file" for e in result.errors)

    def test_unsupported_format(self, tmp_path):
        from validator import FileValidator
        f = tmp_path / "run.xyz"
        f.write_text("data")
        v = FileValidator()
        result = v.validate_file(str(f))
        assert not result.is_valid
        assert any(e.field == "format" for e in result.errors)


class TestMetadataValidator:
    def test_valid_metadata(self):
        from validator import MetadataValidator, ValidationResult
        result = ValidationResult(is_valid=True, file_path="test.csv")
        meta = {
            "sample_id": "AB001-QC-042",
            "instrument_id": "waters_xevo",
            "acquisition_date": "2025-06-01T09:00:00",
            "operator": "jsmith",
            "project_code": "AB001",
            "method_name": "RPLC_POS_30min",
        }
        MetadataValidator().validate(meta, result)
        assert result.is_valid

    def test_missing_required_field(self):
        from validator import MetadataValidator, ValidationResult
        result = ValidationResult(is_valid=True, file_path="test.csv")
        MetadataValidator().validate({"sample_id": "AB001-QC-042"}, result)
        assert not result.is_valid  # operator, project_code, etc. missing

    def test_future_acquisition_date(self):
        from validator import MetadataValidator, ValidationResult
        result = ValidationResult(is_valid=True, file_path="test.csv")
        meta = {
            "sample_id": "AB001-QC-001",
            "instrument_id": "waters_xevo",
            "acquisition_date": "2099-01-01T00:00:00",
            "operator": "jsmith",
            "project_code": "AB001",
            "method_name": "RPLC",
        }
        MetadataValidator().validate(meta, result)
        assert not result.is_valid
        assert any("future" in e.message for e in result.errors)


class TestChromatogramValidator:
    def _make_chrom_df(self, n=200):
        return pd.DataFrame({
            "retention_time_min": [i * 0.05 for i in range(n)],
            "intensity": [float(i * 100) for i in range(n)],
            "channel": ["TIC"] * n,
        })

    def test_valid_chromatogram(self):
        from validator import ChromatogramValidator, ValidationResult
        result = ValidationResult(is_valid=True, file_path="test.csv")
        ChromatogramValidator().validate(self._make_chrom_df(), result)
        assert result.is_valid

    def test_negative_intensities(self):
        from validator import ChromatogramValidator, ValidationResult
        df = self._make_chrom_df()
        df.loc[5, "intensity"] = -100.0
        result = ValidationResult(is_valid=True, file_path="test.csv")
        ChromatogramValidator().validate(df, result)
        assert not result.is_valid

    def test_non_monotonic_rt(self):
        from validator import ChromatogramValidator, ValidationResult
        df = self._make_chrom_df()
        df.loc[10, "retention_time_min"] = df.loc[9, "retention_time_min"] - 0.1
        result = ValidationResult(is_valid=True, file_path="test.csv")
        ChromatogramValidator().validate(df, result)
        assert not result.is_valid


# ---------------------------------------------------------------------------
# Ingestor tests
# ---------------------------------------------------------------------------

class TestLCMSIngestor:
    VALID_META = {
        "sample_id": "AB001-QC-042",
        "instrument_id": "waters_xevo",
        "acquisition_date": "2025-06-01T09:00:00",
        "operator": "jsmith",
        "project_code": "AB001",
        "method_name": "RPLC_POS_30min",
    }

    @patch("ingestor.S3Client")
    def test_ingest_success(self, mock_s3_cls, tmp_path):
        from ingestor import LCMSIngestor

        f = tmp_path / "AB001-QC-042.csv"
        f.write_text("retention_time_min,intensity,channel\n1.0,1000,TIC\n")

        mock_s3 = MagicMock()
        mock_s3.object_exists.return_value = False
        mock_s3_cls.return_value = mock_s3

        ingestor = LCMSIngestor()
        ingestor.s3 = mock_s3

        record = ingestor.ingest_file(str(f), self.VALID_META, skip_validation=True)
        assert record.status in ("success", "skipped_duplicate")


# ---------------------------------------------------------------------------
# Parser tests
# ---------------------------------------------------------------------------

class TestLCMSParser:
    def test_parse_csv_chromatogram(self, tmp_path):
        from pipeline import LCMSParser
        f = tmp_path / "run.csv"
        data = "\n".join([
            "retention_time_min,intensity,channel",
            *[f"{i*0.1:.1f},{i*1000},TIC" for i in range(1, 51)]
        ])
        f.write_text(data)

        parser = LCMSParser()
        run = parser.parse(str(f), {"sample_id": "AB001-QC-042"})
        assert run.chromatogram is not None
        assert len(run.chromatogram) == 50

    def test_parse_csv_peak_table(self, tmp_path):
        from pipeline import LCMSParser
        f = tmp_path / "peaks.csv"
        f.write_text(
            "compound_name,area,height,rt_observed\n"
            "Compound_A,15000,8000,2.34\n"
            "Compound_B,22000,11000,4.56\n"
        )
        parser = LCMSParser()
        run = parser.parse(str(f), {"sample_id": "AB001-QC-042"})
        assert run.peak_table is not None
        assert len(run.peak_table) == 2


# ---------------------------------------------------------------------------
# Transformer tests
# ---------------------------------------------------------------------------

class TestLCMSTransformer:
    def test_chromatogram_normalization(self):
        from pipeline import LCMSParser, LCMSRunData, LCMSTransformer

        chrom_df = pd.DataFrame({
            "retention_time_min": [1.0, 2.0, 3.0],
            "intensity": [100.0, 500.0, 200.0],
            "channel": ["TIC", "TIC", "TIC"],
        })
        run = LCMSRunData(
            run_id="test-run",
            sample_id="AB001-QC-001",
            instrument_id="waters_xevo",
            project_code="AB001",
            acquisition_date="2025-06-01",
            method_name="RPLC",
            operator="jsmith",
            chromatogram=chrom_df,
        )
        transformer = LCMSTransformer()
        result = transformer.transform(run)
        max_norm = result.chromatogram["intensity_normalized"].max()
        assert abs(max_norm - 1.0) < 1e-6

    def test_run_id_propagated(self):
        from pipeline import LCMSRunData, LCMSTransformer

        spectrum_df = pd.DataFrame({
            "mz": [100.0, 200.0],
            "intensity": [5000.0, 3000.0],
            "scan_number": [1, 1],
            "ms_level": [1, 1],
        })
        run = LCMSRunData(
            run_id="test-run-123",
            sample_id="AB001-QC-001",
            instrument_id="waters_xevo",
            project_code="AB001",
            acquisition_date="2025-06-01",
            method_name="RPLC",
            operator="jsmith",
            spectrum=spectrum_df,
        )
        result = LCMSTransformer().transform(run)
        assert (result.spectrum["run_id"] == "test-run-123").all()
