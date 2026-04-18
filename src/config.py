"""
config.py — Centralized configuration for LC-MS Bioanalytical Data Pipeline.
Loads settings from environment variables with safe defaults for local dev.
"""

import os
from dataclasses import dataclass, field
from typing import List


@dataclass
class AWSConfig:
    region: str = os.getenv("AWS_REGION", "us-east-1")
    raw_bucket: str = os.getenv("LCMS_RAW_BUCKET", "lcms-raw-data")
    processed_bucket: str = os.getenv("LCMS_PROCESSED_BUCKET", "lcms-processed-data")
    archive_bucket: str = os.getenv("LCMS_ARCHIVE_BUCKET", "lcms-archive")
    access_key: str = os.getenv("AWS_ACCESS_KEY_ID", "")
    secret_key: str = os.getenv("AWS_SECRET_ACCESS_KEY", "")


@dataclass
class DatabaseConfig:
    host: str = os.getenv("DB_HOST", "localhost")
    port: int = int(os.getenv("DB_PORT", "5432"))
    name: str = os.getenv("DB_NAME", "lcms_db")
    user: str = os.getenv("DB_USER", "lcms_user")
    password: str = os.getenv("DB_PASSWORD", "")

    @property
    def dsn(self) -> str:
        return (
            f"postgresql://{self.user}:{self.password}"
            f"@{self.host}:{self.port}/{self.name}"
        )


@dataclass
class PipelineConfig:
    # Instruments that feed raw data into the pipeline
    supported_instruments: List[str] = field(default_factory=lambda: [
        "waters_xevo", "thermo_orbitrap", "agilent_qtof",
        "sciex_qtrap", "bruker_timstof"
    ])
    # Supported raw data file formats per instrument vendor
    supported_formats: List[str] = field(default_factory=lambda: [
        ".raw", ".wiff", ".d", ".mzML", ".mzXML", ".csv"
    ])
    max_file_size_mb: int = int(os.getenv("MAX_FILE_SIZE_MB", "2048"))
    batch_size: int = int(os.getenv("BATCH_SIZE", "10"))
    retry_attempts: int = int(os.getenv("RETRY_ATTEMPTS", "3"))
    retry_delay_seconds: int = int(os.getenv("RETRY_DELAY_SECONDS", "5"))


@dataclass
class LIMSConfig:
    base_url: str = os.getenv("LIMS_BASE_URL", "https://lims.internal.regeneron.com/api/v2")
    api_key: str = os.getenv("LIMS_API_KEY", "")
    timeout_seconds: int = int(os.getenv("LIMS_TIMEOUT", "30"))


@dataclass
class SDMSConfig:
    base_url: str = os.getenv("SDMS_BASE_URL", "https://sdms.internal.regeneron.com/api/v1")
    api_key: str = os.getenv("SDMS_API_KEY", "")
    timeout_seconds: int = int(os.getenv("SDMS_TIMEOUT", "30"))


@dataclass
class AppConfig:
    aws: AWSConfig = field(default_factory=AWSConfig)
    database: DatabaseConfig = field(default_factory=DatabaseConfig)
    pipeline: PipelineConfig = field(default_factory=PipelineConfig)
    lims: LIMSConfig = field(default_factory=LIMSConfig)
    sdms: SDMSConfig = field(default_factory=SDMSConfig)
    log_level: str = os.getenv("LOG_LEVEL", "INFO")
    environment: str = os.getenv("ENVIRONMENT", "development")


# Singleton config instance used across the application
config = AppConfig()
