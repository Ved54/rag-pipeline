# PipelineIQ implementation record

**Status** · Implemented and tested locally. Start with [the README](README.md). The [walkthrough](docs/WALKTHROUGH.md) covers the operator workflow.

## What changed since the proposal

The original idea used a simulated successful delivery of four files and a 28-row shortfall. The sales project now checks all five exact keys before mapping. The included trace captures an incomplete discovery, a retry and recovery within a single run. Four visible formats do not prove 112 rows reached Bronze. The assistant uses the actual recorded outputs.

The sales project also exports task events and publishes its warehouse. PipelineIQ consumes two event types of interest at the DAG level, MinIO ingestion and API ingestion. It has no connection to warehouse sales records. The evidence boundary is deliberate.

## Delivered milestones

| Stage | Implementation | Verification |
| --- | --- | --- |
| Contracts | Two event traces, five reviewed documents, exact source paths | Validation and malformed input checks |
| Landing | Conditional writes to content-addressed MinIO objects, checksum checks and manifests | Replay, tampered snapshot rejection |
| Operational pipeline | Scheduled sync, event identity checks, latest mapped outcome, discovery set difference | Out-of-order attempts, conflicting replay and failed superseding output |
| Knowledge pipeline | Versioned sections, cached local embeddings and atomic pgvector publication | Single-section change, partial embedding result, rollback, retirement |
| Answer service | Read-only SQL, English full-text search and exact cosine search with reciprocal rank fusion | Actual permission check, model outage and invalid citation tests |
| User interface | Select a run or search guidance, inspect citations, timeline and audits | Streamlit interaction test against live FastAPI |
| Evaluation | 33 answer cases, separate passage selection comparisons and adversarial drills | [Measured results](docs/VERIFICATION.md) |

## Scope decisions

- A separate Compose stack makes the project independently runnable. The optional importer reads the existing sales exports. No need to modify the sales scheduler or expose its credentials.
- The assistant quotes retrieved sections and measured observations. A small local model chooses the evidence sequence. Dates, counters and set differences stay in deterministic code.
- The active guide applies to current operations. Older snapshots are retained for inspection. The app does not infer which policy applied on a historical date.
- The original seven-day schedule was a development estimate. The verification record lists completed checks.

## Further work before an enterprise deployment

Authenticate operators, scope dataset access, isolate service credentials, define retention for sensitive data and rehearse backup recovery. Add monitor alerts for missed schedules and partial audits. Benchmark ingestion and retrieval under realistic volumes before selecting a vector index. To report final DAG state, integrate a read-only Airflow state feed with a documented freshness limit.
