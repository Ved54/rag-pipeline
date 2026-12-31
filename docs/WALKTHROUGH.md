# Trace a retry from source to answer

## 1. Inspect the evidence

Open [the recorded events](../fixtures/missing-psv.json). The logical date identifies the sales partition. The timestamp records when each task emitted evidence. A historical partition can be processed much later. Neither field is the creation time of the PSV object.

In MinIO, open the `pipelineiq` bucket. The `events/` and `documents/` prefixes contain SHA-256-addressed JSON snapshots. Their manifest prefixes hold lists of object keys. Conditional creation prevents the application overwriting an existing snapshot. Readers check the content digest. MinIO administrators can still change or delete objects.

In Airflow inspect the two tasks of each DAG. The first validates and lands inputs. The second receives a manifest key, reads the snapshots and publishes data. Re-running a task can reuse its upstream manifest. Trigger a new DAG run to discover edited inputs.

## 2. Check the database

```sh
docker compose exec db psql -U postgres -d pipelineiq
```

```sql
SELECT run_id, attempt, observed, missing
FROM ops.discovery ORDER BY run_id, attempt;

SELECT dag_id, run_id, ds, dates, status, destinations, total, summary_rows
FROM ops.reconciliation ORDER BY 1,2;

SELECT run_id, source, attempt, rows, null_timestamps, null_order_ids, object_key
FROM ops.run_outputs ORDER BY 1,2;

SELECT dag_id, run_id, task_id, map_index, attempt, object_key, competing_key
FROM ops.observations JOIN ops.disputes ON object_key = original_key
ORDER BY 1,2,3,4,5;

SELECT doc, revision, active, stale, retired, count(c.ordinal) AS sections
FROM knowledge.versions v LEFT JOIN knowledge.chunks c ON c.version_id = v.id
GROUP BY v.id ORDER BY doc, revision;

SELECT doc, revision, pending, withdrawal, failure FROM knowledge.requests ORDER BY doc;

SELECT pipeline, status, counters, finished_at - started_at AS elapsed
FROM audit.ingestions ORDER BY id DESC LIMIT 12;

SELECT * FROM audit.rejects ORDER BY ingestion_id DESC LIMIT 10;
```

The bundled traces produce two independent runs. Expect five MinIO outputs totaling 140 and one API output totaling 62. Never group by date alone. Exit psql with `\q`. Run `./scripts/refresh` and inspect the counters. Expect 11 unchanged events and zero new embeddings with the original files. Unchanged means the content key was already ingested in SQL. The ordinary event replay skips its bytes. Run `./scripts/verify-archive` to read the entire bucket plus the event, dispute and document keys referenced from SQL. The command lists missing or damaged keys and exits nonzero without changing facts. It cannot detect deletion of an unreferenced manifest.

For subscriber totals use `ops.reconciliation.total`. The `ops.run_outputs` view preserves individually observed outputs when a delivery is incomplete or disagrees with its summary. Summing that view yourself bypasses the publication check. The `ops.events` table retains first-seen evidence for inspection. Current disputes link it to competing payloads in `ops.disputes`. A later attempt for the same task and map index supersedes that dispute. Replaying either original does not resolve it.

**Conflicting dates require operator review.** Inspect `dates` and the object keys in the timeline. The entire run stays quarantined if two claims disagree about its date, including on different attempts. A new attempt cannot choose the correct partition. Verify the source in Airflow and export a verified run under a new run ID. The original history stays intact. During upgrade the next sync also fetches older `partition_mismatch` rejects that have an archived key and no stored payload. A missing or damaged key fails sync and needs restoration.

**A disputed retry cause can coexist with a valid output.** Expand the disputed attempt for its object key and alternatives. Compare the snapshots in MinIO. One retry with competing HTTP codes counts once, and the answer withholds the code. A later valid success still contributes its rows.

## 3. Import from the sales project

With the original sales scheduler and its MinIO already running in manual mode, use the following commands from this repository.

```sh
./scripts/import-sales ../airflow-sales-pipeline
./scripts/refresh
```

The importer runs the existing MinIO reader inside the sales scheduler. It lists `sales-landing/ops/` and reads only JSON under the MinIO and API DAG paths. A local validator writes one file per content hash into ignored `local-events/`. Sales credentials stay in the sales stack. The import is an explicit operator action. Future scheduled cycles rescan the local mirror. Repeat the import for new sales events. If an export is missing, the assistant cannot reconstruct it. No writes go back to sales.

## 4. Change one section safely

Start with the original [replay guide](../knowledge/replay.md). Raise its first-line revision from 1 to 2 and change one sentence in the second section. Run `./scripts/refresh`. With an otherwise unchanged corpus the index publishes one document, reuses one section and embeds one. The other four documents remain unchanged. Ask for replay instructions and inspect the version and line numbers.

For a rollback, restore the previous text under revision 3. Older revision numbers are rejected to prevent stale manifests overriding current policy. To retire the guide use a higher revision, set `retired` to true and remove the entire body. Deleting a file alone cannot retire a document.

Each source file uses one JSON metadata line followed by level-two Markdown sections. The filename stem must equal `doc`. Scope `dag_id` to one supported DAG or `*`. Limit each file to 256 KiB. The splitter retains section names and source line ranges, with at most 400 characters per body fragment. The encoder rejects overlong token sequences without silent truncation. Review text before landing. Invalid inputs are excluded and recorded by reference. A rejected or failed replacement can leave a stale last-good version available with a warning.

## 5. Diagnose failures

```sh
docker compose ps
docker compose logs --tail=80 scheduler processor api
docker compose exec scheduler airflow dags list-import-errors
docker compose exec ollama ollama list
curl -fsS http://localhost:8100/refreshes
```

A task may finish with a partial audit if individual inputs are rejected. Check both audit tables. A transport failure raises an exception for Airflow retries. A failed publication rolls back that document, while successful publications of other documents remain available. When Ollama is offline, new embeddings cannot publish. Existing text remains available to keyword search. Restore the service with `./scripts/models` and run `./scripts/refresh`.

For mixed manifests, check `knowledge.requests.pending` alongside `failure`. Registration runs before encoding. If the first document fails, later replacements can have a pending revision with no failure of their own. Each older active version remains stale until publication succeeds. A pending withdrawal is excluded from retrieval immediately.

On a model digest mismatch, compare the installed artifact with [the reviewed pins](../pipelineiq/models.py). Review any intended replacement, update its digest and verify dimension compatibility before reindexing. A different embedding dimension needs a schema migration. The initial schema runs on a fresh volume. The idempotent reliability upgrade also runs during `./scripts/up`. Restart any running old stack with `./scripts/stop` followed by `./scripts/up` to reload the Python code. Re-import prior rejected exports when upgrading an older stack if the input files are no longer in the mirror.

## 6. Reproduce the independent review

Start with `./scripts/up` once to download the models, then `./scripts/stop`. Run `./scripts/review-test` from the repository. This command requires Compose with YAML `!reset` support. It uses its own project name, disposable volumes, a temporary event mirror and no published ports. It reuses the stopped local model cache. Expect an intentional partial audit and disputed runs during the second refresh. Only this disposable stack is used for the mutation, competing events, object corruption, withdrawal and outage drills. Its exit trap removes the disposable services and volumes.

For the UI check, compare the warnings and unknown headline under both generation settings. A failed model call can add a fallback notice. The reconciliation warning comes from the database and stays visible independently.

## 7. Explain the design in an interview

**Why store events separately?** SQL preserves exact attempt identities, set differences and numeric counts. Similarity search finds related advice but cannot reliably add rows or determine a missing filename.

**How do you handle late events?** An event identity includes DAG, run, task, map index, attempt and state. Arrival order does not decide which mapped attempt wins. Duplicate content is skipped. Conflicting payloads with the same identity are rejected. A later failed mapped attempt supersedes its previous success in the current output view.

**Can the assistant hallucinate?** The model can select an irrelevant passage. It cannot introduce arbitrary prose into the answer or query the database. Every displayed selection resolves to a returned SQL observation or a retrieved document section. Relevance still needs evaluation.

**Why keep the hybrid index?** It supports semantic and exact matches in the same database. Compare the measured results before claiming any retrieval lift. Exact search fits this small corpus. Reconsider indexing and latency at larger scale.
