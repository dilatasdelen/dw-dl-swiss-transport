-- Run as gold_loader_user in datavault after the Step Functions workflow succeeds.
-- Publishes the existing validated compact data; no reload or storage resize.
-- Refuses wrong snapshot, active participating writers, failed audits or counts.
\set ON_ERROR_STOP on
\pset pager off
BEGIN;
SET LOCAL lock_timeout = '10s';
DO $$
DECLARE
    publication record;
    recorded record;
    physical record;
    good_audits bigint;
    database_bytes bigint;
BEGIN
    IF current_database() <> 'datavault' THEN
        RAISE EXCEPTION 'Connect to datavault';
    END IF;
    -- Same advisory key as the production bucket loader. Session and
    -- transaction locks conflict, preventing publication during a live load.
    IF NOT pg_try_advisory_xact_lock(649203117) THEN
        RAISE EXCEPTION 'Persistence writer active; publication cancelled';
    END IF;
    SELECT * INTO STRICT publication
    FROM load_audit.persistence_publication WHERE singleton FOR UPDATE;
    IF publication.expected_rows <> 17174568 OR publication.source_report <>
       's3://datavault-v2/quality/gold_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/attempts/f7491ee1db0043599109434240e49b58/report.json' THEN
        RAISE EXCEPTION 'Snapshot does not match the approved scope';
    END IF;
    IF publication.status NOT IN ('loading','ready') THEN
        RAISE EXCEPTION 'Unexpected publication status: %', publication.status;
    END IF;
    SELECT count(*) AS buckets, sum(source_rows) AS source_rows,
           sum(published_rows) AS loaded_rows, sum(key_value_mismatches) AS mismatches
    INTO recorded FROM load_audit.persistence_bucket_loads
    WHERE source_report=publication.source_report;
    IF recorded.buckets <> 32 OR recorded.source_rows IS DISTINCT FROM publication.expected_rows
       OR recorded.loaded_rows IS DISTINCT FROM publication.expected_rows
       OR recorded.mismatches IS DISTINCT FROM 0::numeric THEN
        RAISE EXCEPTION 'Checkpoint reconciliation failed';
    END IF;
    SELECT count(*) INTO good_audits
    FROM load_audit.persistence_bucket_loads b
    JOIN load_audit.gold_load_runs a ON a.run_id=b.audit_run_id
    WHERE b.source_report=publication.source_report AND a.status='succeeded'
      AND a.snapshot_report=b.source_report
      AND a.details->>'implementation'='persistence-full-bucket-v2'
      AND (a.details->>'bucket_id')::integer=b.bucket_id
      AND (a.details->>'source_rows')::bigint=b.source_rows
      AND (a.details->>'stage_rows')::bigint=b.source_rows
      AND (a.details->>'physical_rows')::bigint=b.published_rows
      AND (a.details->>'key_value_mismatches')::bigint=0;
    IF good_audits <> 32 THEN
        RAISE EXCEPTION 'Not all buckets have matching successful validation audits';
    END IF;
    WITH actual AS (
        SELECT bucket_id,count(*) AS actual_rows
        FROM gold.network_persistence_data GROUP BY bucket_id
    ), expected AS (
        SELECT bucket_id,published_rows FROM load_audit.persistence_bucket_loads
        WHERE source_report=publication.source_report
    )
    SELECT count(*) AS buckets,sum(a.actual_rows) AS actual_rows,
           count(*) FILTER (WHERE a.actual_rows IS DISTINCT FROM e.published_rows) AS mismatches
    INTO physical FROM actual a FULL JOIN expected e USING(bucket_id);
    IF physical.buckets <> 32 OR physical.actual_rows IS DISTINCT FROM publication.expected_rows
       OR physical.mismatches <> 0 THEN
        RAISE EXCEPTION 'Physical bucket reconciliation failed';
    END IF;
    database_bytes := pg_database_size(current_database());
    IF database_bytes > 12884901888 THEN
        RAISE EXCEPTION 'Database exceeds the reviewed 12GiB guard; inspect storage before publication';
    END IF;
    UPDATE load_audit.persistence_publication
    SET status='ready',updated_at=clock_timestamp(),
        details=details || jsonb_build_object(
            'reconciled_at',clock_timestamp(), 'checked_buckets',32,
            'actual_rows',physical.actual_rows, 'bucket_count_mismatches',0,
            'audit_key_value_mismatches',0, 'database_bytes_at_publication',database_bytes,
            'workflow_execution','arn:aws:states:us-east-1:144911976943:execution:datavault-persistence-sequence:9b4fd44a-df25-4d07-b9b3-1cc63774dde3')
    WHERE singleton;
    RAISE NOTICE 'Verified 32 buckets / % rows; persistence publication ready',physical.actual_rows;
END $$;
COMMIT;

SELECT status,expected_rows,updated_at,details->>'checked_buckets' AS checked_buckets,
       details->>'actual_rows' AS verified_rows
FROM load_audit.persistence_publication WHERE singleton;
SELECT pg_size_pretty(pg_database_size(current_database())) AS database_size;
SELECT pg_size_pretty(sum(pg_total_relation_size(relid))::bigint) AS persistence_table_and_indexes
FROM pg_partition_tree('gold.network_persistence_data') WHERE isleaf;
