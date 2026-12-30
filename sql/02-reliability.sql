-- Additive upgrade for both the original local volume and new installations.
BEGIN;
CREATE TABLE IF NOT EXISTS ops.disputes (
 original_key text NOT NULL, competing_key text PRIMARY KEY,
 payload jsonb NOT NULL, recorded_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS disputed_original ON ops.disputes(original_key);
CREATE TABLE IF NOT EXISTS knowledge.requests (
 doc text PRIMARY KEY, revision int NOT NULL, withdrawal boolean NOT NULL,
 failure text, pending boolean NOT NULL DEFAULT true
);

-- Preserve the evidence for every attempt. A later attempt supersedes a
-- dispute for that task and map index. Never fall back to an older success.
CREATE OR REPLACE VIEW ops.observations AS
 SELECT e.*, EXISTS(SELECT FROM ops.disputes d WHERE d.original_key=e.object_key) AS disputed,
        max(attempt) OVER (PARTITION BY dag_id,run_id,task_id,map_index) AS newest
 FROM ops.events e;

CREATE OR REPLACE VIEW ops.discovery AS
 SELECT dag_id,run_id,attempt,event_time,metrics->'expected' AS expected,
        metrics->'observed' AS observed,
        ARRAY(SELECT jsonb_array_elements_text(metrics->'expected')
              EXCEPT SELECT jsonb_array_elements_text(metrics->'observed')
              ORDER BY 1) AS missing
 FROM ops.observations WHERE state='discovered' AND NOT disputed;

CREATE OR REPLACE VIEW ops.reconciliation AS
 WITH current AS (
   SELECT *, task_id IN ('ingest_format','extract_api_orders') AND state='success' AS output,
          task_id='summarize_ingestion' AND state='success' AS summary,
          count(*) OVER (PARTITION BY dag_id,run_id,task_id,map_index) AS states
   FROM ops.observations WHERE attempt=newest
 ), totals AS (
   SELECT dag_id,run_id,
     bool_or(disputed OR (states>1 AND (output OR summary))) AS contested,
     -- Protect already-ingested rows from older deployments as well.
     bool_or(CASE WHEN output THEN
          greatest((metrics->>'null_order_ids')::bigint,(metrics->>'null_timestamps')::bigint)
          > (metrics->>'row_count')::bigint
        WHEN summary THEN
          greatest((metrics->>'total_null_order_ids')::bigint,(metrics->>'total_null_timestamps')::bigint)
          > (metrics->>'total_rows')::bigint
        ELSE false END) AS invalid_counters,
     count(*) FILTER (WHERE output) AS outputs,
     count(DISTINCT metrics->>'source_system') FILTER (WHERE output) AS sources,
     count(DISTINCT metrics->>'output_uri') FILTER (WHERE output) AS destinations,
     sum((metrics->>'row_count')::bigint) FILTER (WHERE output) AS observed,
     max((metrics->>'total_rows')::bigint) FILTER (WHERE summary) AS reported,
     max((metrics->>'files_processed')::int) FILTER (WHERE summary) AS files
   FROM current GROUP BY dag_id,run_id
 ), checked AS (
   SELECT *,CASE
     WHEN contested THEN 'disputed'
     WHEN invalid_counters THEN 'invalid_counters'
     WHEN outputs<>sources OR outputs<>destinations THEN 'duplicate_destination'
     WHEN reported IS NOT NULL AND (reported IS DISTINCT FROM observed OR files<>outputs)
          THEN 'summary_mismatch'
     WHEN outputs=0 THEN 'unknown'
     WHEN dag_id='ingest_minio_files' AND outputs<>5 THEN 'incomplete'
     WHEN reported IS NULL THEN 'observed'
     ELSE 'reconciled' END AS status
   FROM totals
 )
 SELECT dag_id,run_id,status,
        CASE WHEN status IN ('observed','reconciled') THEN observed END AS total,
        CASE WHEN NOT contested THEN reported END AS summary_rows,
        CASE WHEN NOT contested THEN destinations END AS destinations
 FROM checked;

CREATE OR REPLACE VIEW ops.run_outputs AS
 SELECT dag_id,run_id,attempt,event_time,map_index,metrics->>'source_system' AS source,
        (metrics->>'row_count')::int AS rows,metrics->>'output_uri' AS uri
 FROM ops.observations JOIN ops.reconciliation USING(dag_id,run_id)
 WHERE attempt=newest AND task_id IN ('ingest_format','extract_api_orders')
 AND state='success' AND status NOT IN ('disputed','duplicate_destination','invalid_counters');

GRANT SELECT ON ops.disputes,ops.observations,ops.reconciliation,knowledge.requests
 TO iq_reader,iq_writer;
GRANT INSERT ON ops.disputes TO iq_writer;
GRANT INSERT,UPDATE ON knowledge.requests TO iq_writer;
COMMIT;
