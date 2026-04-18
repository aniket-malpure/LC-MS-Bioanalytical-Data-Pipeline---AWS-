-- schema.sql — PostgreSQL schema for LC-MS Bioanalytical Data Pipeline
-- Tables: lcms_runs, lcms_peaks, pipeline_audit_log

-- ─────────────────────────────────────────────────────────────────────────
-- Run-level header table (one row per LC-MS instrument run)
-- ─────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS lcms_runs (
    run_id           TEXT        PRIMARY KEY,
    sample_id        TEXT        NOT NULL,
    instrument_id    TEXT,
    project_code     TEXT,
    acquisition_date TEXT,
    method_name      TEXT,
    operator         TEXT,
    processed_at     TIMESTAMPTZ DEFAULT NOW(),
    created_at       TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_lcms_runs_sample    ON lcms_runs (sample_id);
CREATE INDEX IF NOT EXISTS idx_lcms_runs_project   ON lcms_runs (project_code);
CREATE INDEX IF NOT EXISTS idx_lcms_runs_acq_date  ON lcms_runs (acquisition_date);
CREATE INDEX IF NOT EXISTS idx_lcms_runs_instrument ON lcms_runs (instrument_id);

-- ─────────────────────────────────────────────────────────────────────────
-- Peak-level results (one row per compound per run)
-- ─────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS lcms_peaks (
    id              BIGSERIAL   PRIMARY KEY,
    run_id          TEXT        NOT NULL REFERENCES lcms_runs (run_id) ON DELETE CASCADE,
    compound_name   TEXT        NOT NULL,
    area            DOUBLE PRECISION,
    height          DOUBLE PRECISION,
    rt_observed     DOUBLE PRECISION,   -- retention time in minutes
    sn_ratio        DOUBLE PRECISION,   -- signal-to-noise ratio
    qc_flag         TEXT,               -- PASS | FAIL | REVIEW
    processed_at    TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (run_id, compound_name)
);

CREATE INDEX IF NOT EXISTS idx_lcms_peaks_run_id       ON lcms_peaks (run_id);
CREATE INDEX IF NOT EXISTS idx_lcms_peaks_compound      ON lcms_peaks (compound_name);
CREATE INDEX IF NOT EXISTS idx_lcms_peaks_qc_flag       ON lcms_peaks (qc_flag);

-- ─────────────────────────────────────────────────────────────────────────
-- Pipeline audit log (lineage and observability)
-- ─────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS pipeline_audit_log (
    id          BIGSERIAL   PRIMARY KEY,
    run_id      TEXT,
    stage       TEXT        NOT NULL,   -- EXTRACT | VALIDATE | PARSE | TRANSFORM | LOAD | LIMS_SYNC
    status      TEXT        NOT NULL,   -- success | failed | skipped
    message     TEXT,
    extra       JSONB,
    logged_at   TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_audit_run_id  ON pipeline_audit_log (run_id);
CREATE INDEX IF NOT EXISTS idx_audit_stage   ON pipeline_audit_log (stage);
CREATE INDEX IF NOT EXISTS idx_audit_status  ON pipeline_audit_log (status);
CREATE INDEX IF NOT EXISTS idx_audit_logged  ON pipeline_audit_log (logged_at);

-- ─────────────────────────────────────────────────────────────────────────
-- Analytical view: per-project QC summary for dashboards
-- ─────────────────────────────────────────────────────────────────────────
CREATE OR REPLACE VIEW v_project_qc_summary AS
SELECT
    r.project_code,
    r.instrument_id,
    DATE_TRUNC('week', r.acquisition_date::DATE) AS week_start,
    COUNT(DISTINCT r.run_id)                      AS total_runs,
    COUNT(p.id)                                   AS total_peaks,
    AVG(p.sn_ratio)                               AS avg_sn_ratio,
    SUM(CASE WHEN p.qc_flag = 'FAIL' THEN 1 ELSE 0 END) AS failed_peaks,
    ROUND(
        100.0 * SUM(CASE WHEN p.qc_flag = 'PASS' THEN 1 ELSE 0 END)
        / NULLIF(COUNT(p.id), 0), 2
    )                                             AS pass_rate_pct
FROM lcms_runs r
LEFT JOIN lcms_peaks p ON p.run_id = r.run_id
GROUP BY r.project_code, r.instrument_id, week_start
ORDER BY week_start DESC;
