# Local verification record

Reproduce with `./scripts/up` and `./scripts/test` against the supplied documents and examples. Keep Ollama running for the live tests. The evaluation script exits nonzero on an expected-answer miss, missing hybrid heading, invalid citation or unintended generation fallback. The test suite intentionally records a partial snapshot audit for a malformed test file. It never replaces an active runbook with test content outside a rollback transaction.

## Results

| Check | Observed |
| --- | --- |
| Automated tests | 45 passed, no skips |
| Package integrity | Both Python environments passed pip check |
| Airflow | Both scheduled runs and both manually triggered runs succeeded. Zero DAG import errors |
| Development cases 01–27 | 27 of 27 expected answer fragments present |
| Additional paraphrases 28–33 | 6 of 6 expected answer fragments present |
| PostgreSQL full-text baseline | Expected section in the first three for 18 of 20 document questions |
| Full-text plus pgvector | Expected section in the first three for 20 of 20 document questions |
| Evidence integrity | 25 of 25 model-assisted responses consisted of resolvable evidence. Eight other requests took the policy path |
| Streamlit | Submitted a question through the live API, checked metrics and switched to unscoped search |
| Read-only access | The reader role was denied a DELETE even with transaction read-only mode disabled |

The [question set](../incident-eval.csv) is small, synthetic and visible during development. The evaluator checks for an expected substring in each visible response, matching section headings in retrieval results and exact equality of rendered evidence to its source. These checks do not score prose quality, exclude irrelevant additional passages or establish a general accuracy rate.

The first 27-case run passed 24 answer checks. Three misses involved the exact landing key, post-recovery checks and the earlier incident. The assistant now derives the key from the run partition and uses separate evidence choices for guidance and history. Six additional questions probe paraphrases. Keyword retrieval missed the expected sections for cases 29 and 30, about throttling and malformed datetimes. Hybrid retrieval found both. These are useful examples for inspecting the retrieval code.

## Environment and reproducibility

- Docker Desktop on Apple Silicon with approximately 8 GB assigned to Docker. CPU-only local inference.
- A clean copy used a separate Compose project, new credentials, fresh PostgreSQL, MinIO and Airflow state, cached image layers and an existing model volume. The initial setup downloaded the images and models.
- The database image contains PostgreSQL 16 and pgvector. The scheduler uses Airflow 3.4.1. [Compose](../compose.yaml) and both Dockerfiles pin the base images.
- MiniLM emits 384-dimensional vectors. Qwen 2.5 1.5B selects evidence with temperature zero. [Model pins](../pipelineiq/models.py) include full artifact digests.
- [Application dependencies](../requirements.txt) are locked for Python 3.11 on Linux ARM64. The Airflow image specifies direct package versions. Other platforms have not been exercised.

## Failure and replay drills

1. **Duplicate delivery.** Loaded the nine recorded events twice. The second pass reported all nine unchanged. The included API fixture contributes two independent observations.
2. **Integration boundary.** An isolated MinIO service received the nine event payloads labeled with a separate run ID. The import script read them through the sales project's Python image and MinIO adapter. Airflow loaded all 20 events including both fixtures and left all 20 unchanged on the next run. The API listed three distinct runs, including two with the same logical date. The original sales stack and databases stayed stopped.
3. **Incomplete discovery.** Tested first-discovery evidence alone. It identifies the missing PSV format and leaves row counts unknown. Reversing event delivery still reconstructs the two attempts. A superseding failed mapped attempt invalidates its earlier output and exposes the summary mismatch.
4. **Incremental refresh.** The initial publication embedded ten sections across five documents. An unchanged refresh made zero new document embeddings. In the disposable stack, a changed replay section and an injected empty embedding batch left revision 1 active with a stale flag. Restoring the encoder published revision 2 with one new embedding and one reused section. A repeat embedded zero.
5. **Degraded operation.** Simulated unavailable model endpoints and an invalid citation. Verified keyword retrieval and direct evidence fallback. Checked retired guidance, malformed documents and corrupt snapshots.
