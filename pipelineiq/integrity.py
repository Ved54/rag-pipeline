"""Read-only verification of retained MinIO objects and durable references."""

from contextlib import closing

import psycopg2
from botocore.exceptions import BotoCoreError, ClientError

from pipelineiq.storage import BUCKET, client, get


def verify(db, s3):
    with db.cursor() as cur:
        cur.execute("""SELECT object_key FROM ops.events
                       UNION SELECT competing_key FROM ops.disputes
                       UNION SELECT object_key FROM knowledge.versions""")
        keys = {row[0] for row in cur}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET):
        keys.update(item["Key"] for item in page.get("Contents", []))
    errors = {}
    for key in sorted(keys):
        try:
            get(s3, key)
        except (ValueError, ClientError, BotoCoreError) as exc:
            errors[key] = type(exc).__name__
    return len(keys), errors


if __name__ == "__main__":
    with closing(psycopg2.connect("")) as db:
        db.set_session(readonly=True)
        count, errors = verify(db, client())
        for key, reason in errors.items():
            print(key, reason)
        print(f"Checked {count} archive keys, {len(errors)} failures.")
        raise SystemExit(bool(errors))
