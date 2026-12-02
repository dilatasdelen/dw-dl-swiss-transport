-- Run once as datavault_admin in datavault, before the small-summary loader.
-- No Gold rows are changed. This file does not grant table-creation access.
\set ON_ERROR_STOP on
BEGIN;
CREATE SCHEMA IF NOT EXISTS load_audit;
CREATE TABLE load_audit.gold_load_runs (
    run_id text PRIMARY KEY,
    snapshot_report text NOT NULL,
    manifest_sha256 text NOT NULL,
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    finished_at timestamptz,
    status text NOT NULL CHECK (status IN ('running','succeeded','failed')),
    details jsonb NOT NULL DEFAULT '{}'::jsonb,
    error_type text
);
GRANT USAGE ON SCHEMA load_audit TO gold_loader;
GRANT SELECT, INSERT, UPDATE ON load_audit.gold_load_runs TO gold_loader;
-- Needed for session-local staging tables only, not permanent gold tables.
GRANT TEMPORARY ON DATABASE datavault TO gold_loader;
COMMIT;
