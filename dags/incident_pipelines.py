"""No I/O at parse time. Only immutable manifest keys travel through XCom."""

from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, task

DEFAULTS = {
    "start_date": datetime(2025, 1, 1, tzinfo=UTC),
    "catchup": False,
    "max_active_runs": 1,
    "tags": ["pipelineiq"],
    "default_args": {
        "retries": 2,
        "retry_delay": timedelta(seconds=10),
        "retry_exponential_backoff": True,
        "execution_timeout": timedelta(minutes=10),
    },
}


@dag(schedule="0 */6 * * *", **DEFAULTS)
def index_knowledge():
    @task
    def snapshot_documents():
        from pipelineiq.knowledge import snapshot

        return snapshot()

    @task
    def publish_sections(manifest):
        from pipelineiq.knowledge import index

        return index(manifest)

    publish_sections(snapshot_documents())


@dag(schedule="*/15 * * * *", **DEFAULTS)
def sync_sales_runs():
    @task
    def snapshot_events():
        from pipelineiq.events import snapshot

        return snapshot()

    @task
    def reconcile_events(manifest):
        from pipelineiq.events import sync

        return sync(manifest)

    reconcile_events(snapshot_events())


index_knowledge()
sync_sales_runs()
