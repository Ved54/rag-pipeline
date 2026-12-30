# PipelineIQ re-review handoff

This revision addresses the eight findings against commit `efe5eda`. The project is a local incident investigation tool for two sales ingestion DAGs. Counts are statements from exported task events. It does not inspect Bronze objects, establish final Airflow state or query warehouse financials.

## Reproduce the checks

With Docker Desktop running, use a shell in the repository root. The first two commands populate the local model cache and stop the normal project. Skip them if the `pipelineiq_models` volume already exists and the stack is stopped.

```sh
./scripts/up
./scripts/stop
./scripts/review-test
```

[The review script](../scripts/review-test) starts a separate Compose project with fresh DB, object, configuration and log volumes. It reuses the stopped model cache, binds the code read-only, substitutes a temporary event mirror and removes host port mappings. Use Compose with `!reset` support. The localhost link printed by the underlying startup script applies to normal startup. The review stack communicates inside its network.

The script deliberately stops its own model service, modifies one disposable snapshot, and retires the disposable copy of the replay guide. The ordinary [test script](../scripts/test) contains no such drills. The exit trap tears down the review project. The test for quarantine intentionally creates partial ingestion audits. Do not interpret successful DAG execution as a guarantee that every input was accepted.

## Findings and regression evidence

| Finding | Change | Check |
| --- | --- | --- |
| 1. Conflicting measurements | [Ingestion](../pipelineiq/events.py) commits all new variants for a run together under one transaction lock. First-seen bytes remain inspectable. Alternative keys and payloads enter `ops.disputes`. The latest disputed attempt blocks the total. | All six 62/620 run IDs returned `disputed`. Separate batches in both orders, simultaneous writers, late correct CSV after 333, exact replay and resolution by attempt three were exercised. |
| 2. Duplicate destinations | [SQL reconciliation](../sql/02-reliability.sql) compares unique sources and URIs after selecting current attempts. The [API](../pipelineiq/retrieval.py) and [dashboard](../pipelineiq/ui.py) use the same nullable total. | Duplicate CSV under a different map index with and without a summary, a changed row count, a mismatched summary and a newer failure all suppressed the total. Streamlit displayed warnings with generation enabled and disabled. Duplicate and mismatch checks also ran offline. |
| 3. Missing or mismatched evidence | Resolve explicit DAG and ISO-date conflicts before answering. Use observed output for counts, and label comparisons as observed versus expected. | Discovery alone and HTTP 429 alone gave unknown, with no normal volume substituted. An API question on MinIO and a different date returned a scope notice with no unrelated report. Checked both generation settings. |
| 4. Stale and withdrawn guidance | [Knowledge requests](../pipelineiq/knowledge.py) retain the highest revision and failure independently of publication. A withdrawal is processed before encoder work. Retrieval excludes pending withdrawals. | An empty embedding batch left v1 stale. Old v1 replay preserved the warning. Retrying v2 embedded one section and reused one. With Ollama stopped, v3 retired the guide with zero embeddings. Old v2 replay failed to resurrect it. Keyword and restored hybrid search excluded it. |
| 5. False-positive audit test | [The quarantine assertion](../tests/test_ingestion.py) checks the exact source, reason, batch ID, counters and status twice. | Suppressing the rejection write caused the targeted assertion to fail both with zero historical rejects and with two. The drill treats only that expected failure as success. |
| 6. Impossible counters | Each null metric is independently bounded by its corresponding total. Overlap is allowed. The SQL upgrade also withholds old inconsistent observations. | File, API and summary tests cover negative values, booleans, fractions, overflow, excess nulls, overlapping nulls and an invalid legacy record. |
| 7. Evaluation blind spots | [The evaluator](../pipelineiq/evaluate.py) checks expected response types, required IDs, prohibited phrases, totals derived independently from JSON, and cited section text. It measures selected evidence separately from forced evidence. | A correct fragment with an added 620-row claim fails. Missing-output tests require unknown. Selection results below include misses. |
| 8. Snapshot integrity | [Archive verification](../pipelineiq/integrity.py) rereads retained objects plus durable SQL references. Normal sync skips already ingested keys. | Replacing accepted bytes caused the integrity check to identify the exact damaged key while SQL retained 62. After restoration, the final check covered 107 keys with zero failures. |

The [adversarial test harness](../tests/review_drill.py) exercises the running services. The [regression tests](../tests/test_reliability.py) add isolated transactional checks. On the deliberate conflict refresh, Airflow succeeded with a partial sync audit. It inserted 46 primary events, recorded six conflicts and skipped 11 unchanged events. The refresh summary listed all 12 affected runs.

## What the numbers measure

| Test | Result |
| --- | --- |
| Airflow metadata | Two scheduled and two manual runs succeeded with zero import errors |
| Unmodified traces | Five MinIO destinations reconciled at 140, one API destination observed at 62 |
| Pytest | 85 passed, no skips |
| Package compatibility | Both Python environments passed pip check |
| [Visible regression questions](../incident-eval.csv) | 33/33 matched the specified checks |
| Evidence resolution | 25/25 model-assisted answers had source matches. Eight requests followed policy rules |
| Retrieval on 20 heading-labelled questions | Keyword 18/20 and hybrid 20/20 at rank three |
| [Reviewer questions](../tests/selection.csv) | Direct extraction 12/12, Qwen 12/12 selected the target heading |
| [Additional holdout questions](../tests/holdout.csv) | Direct extraction 8/8, Qwen 7/8 selected the target heading |

For the last two rows, a hit requires the target heading among selected IDs **before** the application appends mandatory evidence. The baseline takes the first three eligible choices without calling Qwen. Both paths use the same routing and hybrid retrieval. On the first review comparison both methods scored 10/12. Instructions about preparing to clear tasks were mistaken for a request to execute them, and a page total was mistaken for an observed volume. The 12-question results reflect routing changes after inspecting those misses.

On the additional eight prompts, Qwen missed “Where can an operator check quarantine reasons?” Direct extraction included the appropriate passage. This small comparison gives no evidence that Qwen improves coverage. A hit can still include extraneous passages. The answer evaluator recognizes common numerical claims and checks selected facts, with no guarantee of semantic correctness for arbitrary questions.

## Upgrade and limits

The review ran locally on Apple Silicon, Docker Compose v2.40.3, PostgreSQL 16 with pgvector, Airflow 3.4.1 and the [pinned MiniLM and Qwen models](../pipelineiq/models.py). It reused downloaded models and cached image layers. An additional disposable database initialized from the original schema accepted the additive upgrade. Existing project volumes receive the SQL upgrade on the next normal `./scripts/up`. Re-present any historical conflicting exports no longer in the local mirror to reconstruct disputes.

The importer remains an explicit, read-only bridge to the sales project's exported JSON. This review used synthetic traces and controlled conflicting variants. It did not connect to the owner's live sales system. Scope detection uses a limited English vocabulary and ISO dates. The archive scan cannot detect deletion of an unreferenced key. These checks support a local portfolio demonstration.
