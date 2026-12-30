{"doc":"replay","revision":1,"dag_id":"*","retired":false}
## Before replay or backfill
1. Check the run ID, logical date and upstream readiness. Confirm exact input keys or the API count for that partition.
2. Inspect raw.load_history and raw.held_orders before clearing tasks. Preserve evidence and avoid regenerating corrected data.
3. Have an operator clear only the affected tasks for the original logical date. PipelineIQ cannot trigger a replay.
## After recovery
Compare the new attempt with the original discovery, mapped outputs and summary. Check raw.publication_history for the input digests and revision. Reconcile Bronze counts with accepted, duplicate and quarantined orders. Verify daily Gold revenue separately for INR and USD before resending a report.
