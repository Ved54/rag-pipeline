"""Section-aware incremental indexing with explicit tombstones."""

import json
import re
from contextlib import closing
from pathlib import Path

import psycopg2

from pipelineiq import models
from pipelineiq.events import API, FILES
from pipelineiq.storage import (
    LIMIT,
    audit,
    client,
    digest,
    ensure_bucket,
    get,
    put,
    reject,
)

PROCESSOR = "sections-v1"
SENSITIVE = re.compile(
    r"(?i)\b(password|api[_ -]?key|secret|authorization|bearer|raw_record|customer_id|order_id)\b|[\w.+-]+@[\w.-]+\.\w+|AKIA[A-Z0-9]{16}|://[^/\s]+:[^/\s]+@|PRIVATE KEY"
)


def chunks(body):
    title, text, start, end = None, "", 0, 0
    for n, line in enumerate(body.splitlines(), 2):
        if line.startswith("## "):
            if title and not text:
                raise ValueError("Empty section")
            if text:
                yield title, start, end, text
            title, text = line[3:].strip(), ""
            if not title or len(title) > 90:
                raise ValueError("Bad heading")
            continue
        for word in line.split():
            if not title or len(word) > 120:
                raise ValueError("Expected section or shorter token")
            if len(text) + len(word) > 399:
                yield title, start, end, text
                text = ""
            if not text:
                start = n
            text = (text + " " + word).strip()
            end = n
    if not text:
        raise ValueError("Empty document or section")
    yield title, start, end, text


def parse(name, raw):
    header, _, body = raw.partition("\n")
    meta = json.loads(header)
    if (
        not isinstance(meta, dict)
        or set(meta) != {"doc", "revision", "dag_id", "retired"}
        or not re.fullmatch(r"[a-z][a-z0-9-]{0,60}", name)
        or meta["doc"] != name
        or meta["dag_id"] not in [FILES, API, "*"]
        or type(meta["retired"]) is not bool
        or type(meta["revision"]) is not int
        or not 1 <= meta["revision"] < 2**31
        or SENSITIVE.search(raw)
        or "\x00" in raw
    ):
        raise ValueError("Document rejected")
    if meta["retired"]:
        if body.strip():
            raise ValueError("Tombstones must be empty")
    else:
        list(chunks(body))
    return dict(meta, body=body)


def snapshot():
    s3 = client()
    manifest = []
    with audit("knowledge.snapshot") as (cur, batch, stats):
        ensure_bucket(s3)
        for path in sorted(Path("knowledge").glob("*.md")):
            stats["discovered"] += 1
            try:
                if path.is_symlink() or path.stat().st_size > LIMIT:
                    raise ValueError("Unsupported file")
                doc = parse(path.stem, path.read_text(encoding="utf8"))
            except (ValueError, TypeError):
                stats["rejected"] += 1
                reject(cur, batch, digest(path.name.encode()), "invalid_document")
                cur.execute(
                    "UPDATE knowledge.versions SET stale=true WHERE active AND doc=%s", (path.stem,)
                )
                continue
            manifest.append(put(s3, "documents", doc))
        if not manifest:
            raise ValueError("No approved documents")
        return put(s3, "knowledge-manifests", manifest)


def publish(cur, doc, key, model):
    name, rev = doc["doc"], doc["revision"]
    cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (name,))
    cur.execute(
        """SELECT revision,digest,model,processor FROM knowledge.versions
                   WHERE doc=%s AND active FOR UPDATE""",
        (name,),
    )
    prev = cur.fetchone()
    checksum = key.split("/")[-1].split(".")[0]
    if prev and (prev[0] > rev or prev[0] == rev and prev[1] != checksum):
        if prev[0] == rev:
            cur.execute("UPDATE knowledge.versions SET stale=true WHERE doc=%s AND active", (name,))
        return {"rejected": 1}
    if prev == (rev, checksum, model, PROCESSOR):
        cur.execute("UPDATE knowledge.versions SET stale=false WHERE doc=%s AND active", (name,))
        return {"unchanged": 1}

    parts = [] if doc["retired"] else list(chunks(doc["body"]))
    hashes = [digest((h + "\n" + text).encode()) for h, _, _, text in parts]
    cur.execute(
        "SELECT hash FROM knowledge.embeddings WHERE model=%s AND hash=ANY(%s)", (model, hashes)
    )
    cached = {r[0] for r in cur}
    todo = list(
        {
            k: h + "\n" + t
            for k, (h, _, _, t) in zip(hashes, parts, strict=True)
            if k not in cached
        }.items()
    )
    for offset in range(0, len(todo), 16):
        group = todo[offset : offset + 16]
        vectors = models.embed([t for _, t in group])
        models.validate(vectors, len(group))
        for (k, _), v in zip(group, vectors, strict=True):
            cur.execute(
                """INSERT INTO knowledge.embeddings VALUES(%s,%s,%s::vector)
                           ON CONFLICT DO NOTHING""",
                (model, k, v),
            )
    if todo and models.version(models.EMBED) != model:
        raise RuntimeError("Embedding model changed during indexing")
    cur.execute(
        """INSERT INTO knowledge.versions
                   (doc,revision,digest,model,processor,object_key,dag_id,retired)
                   VALUES(%s,%s,%s,%s,%s,%s,%s,%s)
                   ON CONFLICT (doc,revision,model,processor) DO UPDATE SET stale=false
                   RETURNING id""",
        (name, rev, checksum, model, PROCESSOR, key, doc["dag_id"], doc["retired"]),
    )
    version = cur.fetchone()[0]
    for i, ((heading, start, end, text), k) in enumerate(zip(parts, hashes, strict=True)):
        cur.execute(
            """INSERT INTO knowledge.chunks
                   (version_id,ordinal,heading,first_line,last_line,body,model,hash)
                   VALUES(%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
            (version, i, heading, start, end, text, model, k),
        )
    cur.execute("SELECT count(*) FROM knowledge.chunks WHERE version_id=%s", (version,))
    if cur.fetchone()[0] != len(parts):
        raise ValueError("Incomplete version")
    cur.execute("UPDATE knowledge.versions SET active=false WHERE doc=%s AND active", (name,))
    cur.execute("UPDATE knowledge.versions SET active=true WHERE id=%s", (version,))
    return {
        "retired" if doc["retired"] else "published": 1,
        "embedded": len(todo),
        "reused": len(parts) - len(todo),
    }


def index(manifest):
    s3 = client()
    with audit("knowledge.index") as (log, batch, stats), closing(psycopg2.connect("")) as db:
        model = models.version(models.EMBED)
        stats["embedded"] = 0
        for key in get(s3, manifest):
            doc = get(s3, key)
            try:
                with db, db.cursor() as cur:
                    result = publish(cur, doc, key, model)
            except Exception:
                log.execute(
                    """UPDATE knowledge.versions SET stale=true WHERE active AND doc=%s
                               AND revision<=%s""",
                    (doc["doc"], doc["revision"]),
                )
                raise
            if "rejected" in result:
                reject(log, batch, key, "revision_conflict")
            stats.update(result)
        return dict(stats)
