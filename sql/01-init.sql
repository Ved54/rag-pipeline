\getenv writer WRITER_PASSWORD
\getenv reader READER_PASSWORD
\getenv airflow AIRFLOW_PASSWORD
CREATE ROLE iq_airflow LOGIN PASSWORD :'airflow';
CREATE DATABASE iq_airflow OWNER iq_airflow;
REVOKE CONNECT ON DATABASE iq_airflow FROM PUBLIC;
REVOKE CONNECT ON DATABASE pipelineiq FROM PUBLIC;
CREATE ROLE iq_writer LOGIN PASSWORD :'writer';
CREATE ROLE iq_reader LOGIN PASSWORD :'reader';
GRANT CONNECT ON DATABASE pipelineiq TO iq_writer,iq_reader;
ALTER ROLE iq_reader SET default_transaction_read_only = on;
CREATE EXTENSION vector;
CREATE SCHEMA ops;
CREATE SCHEMA knowledge;
CREATE SCHEMA audit;

CREATE TABLE audit.ingestions (
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 pipeline text NOT NULL, started_at timestamptz DEFAULT now(),
 finished_at timestamptz, status text DEFAULT 'running', counters jsonb, error_type text
);
CREATE TABLE audit.rejects (
 ingestion_id bigint REFERENCES audit.ingestions, source text, reason text
);
CREATE TABLE ops.events (
 dag_id text NOT NULL, run_id text NOT NULL, ds date NOT NULL, task_id text NOT NULL,
 map_index int NOT NULL, attempt int NOT NULL CHECK(attempt>0), state text NOT NULL,
 event_time timestamptz NOT NULL, metrics jsonb NOT NULL, object_key text NOT NULL,
 PRIMARY KEY (dag_id,run_id,task_id,map_index,attempt,state)
);
CREATE INDEX recent ON ops.events(dag_id,run_id,event_time DESC);
CREATE VIEW ops.discovery AS
 SELECT dag_id,run_id,attempt,event_time,metrics->'expected' AS expected,
        metrics->'observed' AS observed,
        ARRAY(SELECT jsonb_array_elements_text(metrics->'expected')
              EXCEPT SELECT jsonb_array_elements_text(metrics->'observed')
              ORDER BY 1) AS missing
 FROM ops.events WHERE state='discovered';
-- Include only the newest outcome of a mapped task. A subsequent failure
-- invalidates its previous output for the purpose of current reconciliation.
CREATE VIEW ops.run_outputs AS
 WITH latest AS (
 SELECT DISTINCT ON (dag_id,run_id,task_id,map_index) *
 FROM ops.events WHERE task_id IN ('ingest_format','extract_api_orders')
 ORDER BY dag_id,run_id,task_id,map_index,attempt DESC,event_time DESC,state
 )
 SELECT dag_id,run_id,attempt,event_time,map_index,metrics->>'source_system' AS source,
 (metrics->>'row_count')::int AS rows,metrics->>'output_uri' AS uri
 FROM latest WHERE state='success';

CREATE TABLE knowledge.versions (
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 doc text NOT NULL, revision int NOT NULL, digest text NOT NULL, model text NOT NULL,
 processor text NOT NULL, object_key text NOT NULL, dag_id text NOT NULL,
 published_at timestamptz DEFAULT now(), active boolean DEFAULT false,
 stale boolean DEFAULT false, retired boolean NOT NULL,
 UNIQUE(doc,revision,model,processor)
);
CREATE UNIQUE INDEX current_version ON knowledge.versions(doc) WHERE active;
CREATE TABLE knowledge.embeddings (
 model text, hash text, embedding vector(384) NOT NULL,
 PRIMARY KEY (model,hash)
);
CREATE TABLE knowledge.chunks (
 version_id bigint REFERENCES knowledge.versions, ordinal int, heading text NOT NULL,
 first_line int NOT NULL, last_line int NOT NULL, body text NOT NULL,
 search tsvector GENERATED ALWAYS AS (to_tsvector('english',heading || ' ' || body)) STORED,
 model text NOT NULL, hash text NOT NULL,
 PRIMARY KEY(version_id,ordinal),
 FOREIGN KEY(model,hash) REFERENCES knowledge.embeddings
);
CREATE INDEX chunk_search ON knowledge.chunks USING gin(search);
GRANT USAGE ON SCHEMA ops,knowledge,audit TO iq_writer,iq_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA ops,knowledge,audit TO iq_writer,iq_reader;
GRANT INSERT ON ops.events,knowledge.chunks,knowledge.embeddings,audit.rejects TO iq_writer;
GRANT INSERT,UPDATE ON knowledge.versions,audit.ingestions TO iq_writer;
