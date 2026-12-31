# PipelineIQ re-review handoff

This revision addresses the five follow-up findings against `53f0f23` and retains the regression checks for the eight original findings against `efe5eda`. The project is a local incident investigation tool for two sales ingestion DAGs. Counts are statements from exported task events. It does not inspect Bronze objects, establish final Airflow state or query warehouse financials.

## Reproduce the checks

With Docker Desktop running, use a shell in the repository root. The first two commands populate the local model cache and stop the normal project. Skip them if the `pipelineiq_models` volume already exists and the stack is stopped.

```sh
./scripts/up
./scripts/stop
./scripts/review-test
```

[The review script](../scripts/review-test) starts a separate Compose project with fresh DB, object, configuration and log volumes. It reuses the stopped model cache, binds the code read-only, substitutes a temporary event mirror and removes host port mappings. Use Compose with `!reset` support. The localhost link printed by the underlying startup script applies to normal startup. The review stack communicates inside its network.

The script deliberately stops its own model service, modifies one disposable snapshot, and retires the disposable copy of the replay guide. The ordinary [test script](../scripts/test) contains no such drills. The exit trap tears down the review project. The test for quarantine intentionally creates partial ingestion audits. Do not interpret successful DAG execution as a guarantee that every input was accepted.

## Second review

| Finding | Implementation and evidence |
| --- | --- |
| 1. Different dates across attempts | [SQL](../sql/02-reliability.sql) derives the date from every distinct claim for a DAG and run ID. Six pairs of 62 and 620, reversed split batches and two racing writers all produced `partition_conflict`, a null date and a null total. HTTP returned both dates for inspection. Streamlit warned and displayed Unknown. Even a fourth attempt could not clear it. |
| 2. Wrong measurement | [Count routing](../pipelineiq/measurements.py) limits selection before calling Qwen. On the modified trace, CSV attempt two contributed 37, PSV contributed 21, CSV had zero null timestamps, the run had four and the total was 142. Both retry paraphrases gave two for a different trace. Checked IDs, visible text and Streamlit with Qwen enabled and disabled. A missing CSV and unknown breakdowns produced no count. |
| 3. Historical retry cause | [Run facts](../pipelineiq/retrieval.py) count a disputed retry once and withhold the code. Two IDs with competing HTTP 429 and 503 reports kept both object keys and the later 62-row success. Neither code appeared as a definitive cause. |
| 4. Mixed revision failure | [Indexing](../pipelineiq/knowledge.py) records pending revisions and marks older published content stale before encoding. An empty embedding response on the first changed guide left both old guides visibly stale. Retrying published both and cleared the warnings. Repeated with the opposite order. The offline withdrawal drill runs after these revisions. |
| 5. Contradictory retry counts | [Evaluation](../pipelineiq/evaluate.py) independently counts retries in fixture JSON. Changing both the text and its evidence to ten retries, or one followed by ten, fails case 15. The original extra 620-row check still runs. |

For date conflicts, the original run stays quarantined. The operator should verify the correct partition at the source and export a corrected run under a new ID. The service has no override that selects one date in place. Two run IDs on the same logical date remain independent.

## First review regression coverage

| Finding | Change | Check |
| --- | --- | --- |
| 1. Conflicting measurements | [Ingestion](../pipelineiq/events.py) commits all new variants for a run together under one transaction lock. First-seen bytes remain inspectable. Alternative keys and payloads enter `ops.disputes`. The latest disputed attempt blocks the total. | All six 62/620 run IDs returned `disputed`. Separate batches in both orders, simultaneous writers, late correct CSV after 333, exact replay and resolution by attempt three were exercised. |
| 2. Duplicate destinations | [SQL reconciliation](../sql/02-reliability.sql) compares unique sources and URIs after selecting current attempts. The [API](../pipelineiq/retrieval.py) and [dashboard](../pipelineiq/ui.py) use the same nullable total. | Duplicate CSV under a different map index with and without a summary, a changed row count, a mismatched summary and a newer failure all suppressed the total. Streamlit displayed warnings with generation enabled and disabled. Duplicate and mismatch checks also ran offline. |
| 3. Missing or mismatched evidence | Resolve explicit DAG and ISO-date conflicts before answering. Use observed output for counts, and label comparisons as observed versus expected. | Discovery alone and HTTP 429 alone gave unknown, with no normal volume substituted. An API question on MinIO and a different date returned a scope notice with no unrelated report. Checked both generation settings. |
| 4. Stale and withdrawn guidance | [Knowledge requests](../pipelineiq/knowledge.py) retain the highest revision and failure independently of publication. A withdrawal is processed before encoder work. Retrieval excludes pending withdrawals. | An empty embedding batch left v1 stale. Old v1 replay preserved the warning. Retrying v2 embedded one section and reused one. With Ollama stopped, v5 retired the guide with zero embeddings. Old v2 replay failed to resurrect it. Keyword and restored hybrid search excluded it. |
| 5. False-positive audit test | [The quarantine assertion](../tests/test_ingestion.py) checks the exact source, reason, batch ID, counters and status twice. | Suppressing the rejection write caused the targeted assertion to fail both with zero historical rejects and with two. The drill treats only that expected failure as success. |
| 6. Impossible counters | Each null metric is independently bounded by its corresponding total. Overlap is allowed. The SQL upgrade also withholds old inconsistent observations. | File, API and summary tests cover negative values, booleans, fractions, overflow, excess nulls, overlapping nulls and an invalid legacy record. |
| 7. Evaluation blind spots | [The evaluator](../pipelineiq/evaluate.py) checks expected response types, required IDs, prohibited phrases, totals derived independently from JSON, and cited section text. It measures selected evidence separately from forced evidence. | A correct fragment with an added 620-row claim fails. Missing-output tests require unknown. Selection results below include misses. |
| 8. Snapshot integrity | [Archive verification](../pipelineiq/integrity.py) rereads retained objects plus durable SQL references. Normal sync skips already ingested keys. | Replacing accepted bytes caused the integrity check to identify the exact damaged key while SQL retained 62. After restoration, the scan verified 175 keys with zero failures. |

The [adversarial test harness](../tests/review_drill.py) exercises the running services. The [regression tests](../tests/test_reliability.py) add isolated transactional checks. On the deliberate conflict refresh, Airflow succeeded with a partial sync audit. Its counters showed 76 inserts, 14 rejections and 11 unchanged events. The refresh summary listed 19 unresolved runs. Two additional runs with contested retry causes kept valid current outputs.

## What the numbers measure

| Test | Result |
| --- | --- |
| Airflow metadata | Two scheduled and two manual runs succeeded with zero import errors |
| Unmodified traces | Five MinIO destinations reconciled at 140, one API destination observed at 62 |
| Pytest | 108 passed, no skips |
| Package compatibility | Both Python environments passed pip check |
| [Visible regression questions](../incident-eval.csv) | 42/42 matched the specified checks |
| Evidence resolution | 33/33 model-assisted answers had source matches. Eight requests followed policy rules and one unsupported breakdown returned unknown |
| Retrieval on 20 heading-labelled questions | Keyword 18/20 and hybrid 20/20 at rank three |
| [Reviewer questions](../tests/selection.csv) | Direct extraction 12/12, Qwen 12/12 selected the target heading |
| [Additional holdout questions](../tests/holdout.csv) | Direct extraction 8/8, Qwen 7/8 selected the target heading |
| [Second reviewer questions](../tests/review_v2.csv) | Direct extraction 8/8, Qwen 8/8 selected the target heading |

For the last three rows, a hit requires the target heading among selected IDs **before** the application appends mandatory evidence. The baseline takes the first three eligible choices without calling Qwen. Both paths use the same routing and hybrid retrieval. On the first review comparison both methods scored 10/12. Instructions about preparing to clear tasks were mistaken for a request to execute them, and a page total was mistaken for an observed volume. Both reviewer question sets are development examples. A regression test keeps questions about expected delivery per input on the runbook path. After the second review, questions about whether mapped ingestion can proceed were routed to guidance.

On the additional eight prompts, Qwen missed “Where can an operator check quarantine reasons?” Direct extraction included the appropriate passage. This small comparison gives no evidence that Qwen improves coverage. A hit can still include extraneous passages. The answer evaluator recognizes common numerical claims and checks selected facts, with no guarantee of semantic correctness for arbitrary questions.

## Upgrade and limits

The review ran locally on Apple Silicon, Docker Compose v2.40.3, PostgreSQL 16 with pgvector, Airflow 3.4.1 and the [pinned MiniLM and Qwen models](../pipelineiq/models.py). It reused downloaded models and cached image layers. A disposable database initialized with the schema from `53f0f23` accepted the SQL upgrade twice. A legacy competing date was retained and blocked the total. Existing project volumes receive the SQL upgrade on the next normal `./scripts/up`. The next event sync also recovers retained MinIO snapshots referenced by older `partition_mismatch` audits. Historical evidence missing from both the archive and the mirror requires restoration from the source.

The importer remains an explicit, read-only bridge to the sales project's exported JSON. This review used synthetic traces and controlled conflicting variants. It did not connect to the owner's live sales system. Scope detection uses a limited English vocabulary and ISO dates. The archive scan cannot detect deletion of an unreferenced key. These checks support a local portfolio demonstration.
