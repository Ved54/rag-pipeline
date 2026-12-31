"""Contract for the two supported sales DAGs. Never ingest arbitrary log text."""

import json
import re
from collections import defaultdict
from contextlib import closing
from datetime import date, datetime
from pathlib import Path

import psycopg2
from psycopg2.extras import Json

from pipelineiq.storage import LIMIT, audit, client, ensure_bucket, get, put, reject

FILES = "ingest_minio_files"
API = "ingest_api_orders"
FORMATS = {"csv", "json", "parquet", "psv", "xlsx"}
TASKS = {
    FILES: {
        "discover_formats",
        "ingest_format",
        "summarize_ingestion",
        "wait_for_dag_generate_synthetic_data",
    },
    API: {"extract_api_orders"},
}
COLUMNS = [
    "dag_id",
    "run_id",
    "ds",
    "task_id",
    "map_index",
    "attempt",
    "state",
    "event_time",
    "metrics",
]


def require(ok):
    if not ok:
        raise ValueError("Invalid event contract")


def landing_uri(ds, fmt):
    ext = "txt" if fmt == "psv" else fmt
    return f"s3://sales-landing/dt={ds}/format={fmt}/orders.{ext}"


def validate(e):
    require(isinstance(e, dict) and set(e) == set(COLUMNS))
    dag, run, ds, task, index, attempt, state, stamp, m = (e[k] for k in COLUMNS)
    require(dag in TASKS and task in TASKS[dag] and isinstance(m, dict))
    require(re.fullmatch(r"[a-zA-Z0-9_+.:~-]{1,250}", run))
    require(date.fromisoformat(ds).isoformat() == ds and datetime.fromisoformat(stamp).tzinfo)
    require(type(index) is int and (-1 <= index <= 1000))
    require((index >= 0) == (task == "ingest_format"))
    require(type(attempt) is int and 0 < attempt < 1000000)
    if state == "discovered":
        require(task == "discover_formats" and set(m) == {"observed", "expected"})
        for names in m.values():
            require(
                isinstance(names, list) and len(names) == len(set(names)) and set(names) <= FORMATS
            )
        require(set(m["expected"]) == FORMATS)
    elif state in ("retry", "failed", "rejected"):
        require(set(m) <= {"error_type", "http_status"})
        require(re.fullmatch("[A-Za-z_][A-Za-z_0-9]{0,99}", m.get("error_type", "Unknown")))
        status = m.get("http_status")
        require(status is None or type(status) is int and 100 <= status <= 599)
    else:
        require(state == "success")
        if task == "summarize_ingestion":
            counts = {
                "files_processed",
                "total_rows",
                "total_null_order_ids",
                "total_null_timestamps",
            }
            require(set(m) == counts)
        else:
            require(task in {"ingest_format", "extract_api_orders"})
            counts = {"row_count", "null_order_ids", "null_timestamps"}
            source = m["source_system"]
            required = counts | {"source_system", "output_uri"}
            if dag == FILES:
                required.add("input_uri")
                require(source in {"minio_" + fmt for fmt in FORMATS})
                fmt = source[6:]
                require(m["input_uri"] == landing_uri(ds, fmt))
            else:
                require(source == "api")
            require(set(m) == required)
            require(m["output_uri"] == f"s3://sales-bronze/dt={ds}/source={source}/data.parquet")
        require(all(type(m[k]) is int and 0 <= m[k] < 2**31 for k in counts))
        summary = task == "summarize_ingestion"
        limit = m["total_rows" if summary else "row_count"]
        prefix = "total_" if summary else ""
        for field in ("null_order_ids", "null_timestamps"):
            require(m[prefix + field] <= limit)
    return e


def snapshot(*, with_batch=False):
    s3 = client()
    keys = set()
    with audit("events.snapshot") as (cur, batch, stats):
        ensure_bucket(s3)
        for root in ("fixtures", "local-events"):
            for path in sorted(Path(root).rglob("*.json")):
                stats["files"] += 1
                try:
                    require(not path.is_symlink() and path.stat().st_size <= LIMIT)
                    data = json.loads(path.read_bytes())
                    items = data if isinstance(data, list) else [data]
                    require(items)
                    for item in items:
                        validate(item)
                except (ValueError, TypeError, KeyError, OverflowError):
                    reject(cur, batch, f"{root}/file-{stats['files']}", "invalid_event_file")
                    stats["rejected"] += 1
                    continue
                for item in items:
                    keys.add(put(s3, "events", item))
        stats["objects"] = len(keys)
        if not keys:
            raise ValueError("No valid events")
        manifest = put(s3, "event-manifests", sorted(keys))
        return (manifest, batch) if with_batch else manifest


def insert(cur, event, key):
    e = validate(event)
    cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (e["dag_id"] + e["run_id"],))
    # Store every valid identity as evidence. Never assign a run's date
    # based on insertion order. SQL checks the union of all retained claims.
    cur.execute(
        """SELECT EXISTS(SELECT FROM ops.events
                         WHERE dag_id=%s AND run_id=%s AND ds<>%s)""",
        (e["dag_id"], e["run_id"], e["ds"]),
    )
    mismatch = cur.fetchone()[0]
    values = [e[c] for c in COLUMNS[:-1]] + [Json(e["metrics"]), key]
    cur.execute(
        """INSERT INTO ops.events VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                   ON CONFLICT DO NOTHING""",
        values,
    )
    if cur.rowcount:
        return "rejected" if mismatch else "inserted"
    cur.execute(
        """SELECT object_key FROM ops.events WHERE dag_id=%s AND run_id=%s
                   AND task_id=%s AND map_index=%s AND attempt=%s AND state=%s""",
        [e[c] for c in ("dag_id", "run_id", "task_id", "map_index", "attempt", "state")],
    )
    existing = cur.fetchone()
    original = existing[0]
    if original == key:
        return "unchanged"
    cur.execute(
        """INSERT INTO ops.disputes(original_key,competing_key,payload)
                   VALUES (%s,%s,%s) ON CONFLICT DO NOTHING""",
        (original, key, Json(e)),
    )
    if not cur.rowcount:
        return "unchanged"
    return "rejected" if mismatch else "disputed"


def sync(manifest):
    s3 = client()
    with audit("events.sync") as (log, batch, stats), closing(psycopg2.connect("")) as db:
        keys = set(get(s3, manifest))
        # Older syncs kept only an audit entry for some rejected dates.
        # Recover those snapshots even when the local mirror has moved on.
        log.execute("""SELECT DISTINCT source FROM audit.rejects a
                       WHERE reason='partition_mismatch'
                         AND NOT EXISTS (SELECT FROM ops.events WHERE object_key=a.source)
                         AND NOT EXISTS (SELECT FROM ops.disputes WHERE competing_key=a.source)""")
        keys.update(source for (source,) in log)
        keys = sorted(keys)
        # A content key uniquely identifies a validated payload. Skip the
        # object read and insertion when that exact event is already durable.
        log.execute(
            """SELECT object_key FROM ops.events WHERE object_key=ANY(%s)
                       UNION SELECT competing_key FROM ops.disputes WHERE competing_key=ANY(%s)""",
            (keys, keys),
        )
        known = {row[0] for row in log}
        stats["unchanged"] = len(known)
        # Validate before publication. All variants for a run become visible
        # in one commit, even if another sync is racing this one.
        groups = defaultdict(list)
        for key in sorted(set(keys) - known):
            event = validate(get(s3, key))
            groups[event["dag_id"], event["run_id"]].append((event, key))
        for items in groups.values():
            with db, db.cursor() as cur:
                for event, key in items:
                    result = insert(cur, event, key)
                    if result in {"disputed", "rejected"}:
                        reject(
                            cur,
                            batch,
                            key,
                            "conflicting_identity"
                            if result == "disputed"
                            else "partition_mismatch",
                        )
                        stats["rejected"] += 1
                    else:
                        stats[result] += 1
        return dict(stats)
