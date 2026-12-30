"""Small, content-addressed snapshots and durable ingestion audits."""

import hashlib
import json
import os
from collections import Counter
from contextlib import closing, contextmanager

import boto3
import psycopg2
from botocore.exceptions import ClientError
from psycopg2.extras import Json

BUCKET = "pipelineiq"
LIMIT = 256 * 1024


def digest(data):
    return hashlib.sha256(data).hexdigest()


def encode(value):
    return json.dumps(value, sort_keys=True, allow_nan=False).encode()


def client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ["S3_ENDPOINT"],
        aws_access_key_id="pipelineiq",
        aws_secret_access_key=os.environ["S3_PASSWORD"],
        region_name="us-east-1",
    )


def ensure_bucket(s3):
    try:
        s3.create_bucket(Bucket=BUCKET)
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "BucketAlreadyOwnedByYou":
            raise


def put(s3, kind, obj):
    body = encode(obj)
    key = f"{kind}/{digest(body)}.json"
    try:
        s3.put_object(
            Bucket=BUCKET, Key=key, Body=body, IfNoneMatch="*", ContentType="application/json"
        )
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "PreconditionFailed":
            raise
    return key


def get(s3, key):
    body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    if key.split("/")[-1] != digest(body) + ".json":
        raise ValueError("Snapshot checksum mismatch")
    return json.loads(body)


def reject(cur, batch, source, reason):
    cur.execute("INSERT INTO audit.rejects VALUES (%s,%s,%s)", (batch, source, reason))


@contextmanager
def audit(name):
    stats = Counter()
    with closing(psycopg2.connect("")) as db, db.cursor() as cur:
        db.autocommit = True
        cur.execute("INSERT INTO audit.ingestions(pipeline) VALUES (%s) RETURNING id", (name,))
        batch = cur.fetchone()[0]
        error = None
        try:
            yield cur, batch, stats
        except Exception as exc:
            error = type(exc).__name__
            raise
        finally:
            status = "failed" if error else "partial" if stats["rejected"] else "success"
            cur.execute(
                """UPDATE audit.ingestions SET finished_at=now(),status=%s,
                           counters=%s,error_type=%s WHERE id=%s""",
                (status, Json(dict(stats)), error, batch),
            )
