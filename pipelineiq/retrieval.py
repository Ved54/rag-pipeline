"""Read-only, fixed SQL for observations. Reciprocal rank fusion for guidance."""

import re

import requests
from psycopg2.extras import RealDictCursor

from pipelineiq import models
from pipelineiq.events import FILES, landing_uri

UNAVAILABLE = (ValueError, RuntimeError, KeyError, TypeError, requests.RequestException)


def rows(db, sql, args=()):
    with db.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(sql, args)
        return [dict(r) for r in cur]


def runs(db):
    return rows(
        db,
        """SELECT dag_id,run_id,ds,max(event_time) AS last_seen,count(*) AS events
                       FROM ops.events GROUP BY dag_id,run_id,ds ORDER BY last_seen DESC""",
    )


def facts(db, dag, run):
    args = (dag, run)
    events = rows(
        db,
        """SELECT ds,event_time,task_id,map_index,attempt,state,metrics,object_key
                         FROM ops.events WHERE dag_id=%s AND run_id=%s
                         ORDER BY event_time,attempt,task_id,map_index,state""",
        args,
    )
    if not events:
        raise LookupError("Unknown DAG and run pair")
    observations = rows(
        db,
        """SELECT attempt,expected,observed,missing FROM ops.discovery
                              WHERE dag_id=%s AND run_id=%s ORDER BY attempt""",
        args,
    )
    outputs = rows(
        db,
        """SELECT source,rows,uri,sum(rows) OVER () AS total FROM ops.run_outputs
                         WHERE dag_id=%s AND run_id=%s ORDER BY source""",
        args,
    )
    summary = rows(
        db,
        """SELECT metrics FROM ops.events WHERE dag_id=%s AND run_id=%s
                          AND task_id='summarize_ingestion' AND state='success'
                          ORDER BY attempt DESC LIMIT 1""",
        args,
    )
    retries = [e for e in events if e["state"] == "retry"]
    texts = {}
    for item in observations:
        n = item["attempt"]
        prefix = (
            f"Discovery attempt {n} saw {len(item['observed'])} of {len(item['expected'])} formats."
        )
        if item["missing"]:
            prefix += " Missing: " + ", ".join(item["missing"]) + "."
            prefix += (
                " Check "
                + ", ".join(landing_uri(events[0]["ds"], fmt) for fmt in item["missing"])
                + "."
            )
        texts[f"D{n}"] = prefix
    if retries:
        codes = [
            str(e["metrics"]["http_status"]) for e in retries if e["metrics"].get("http_status")
        ]
        texts["R"] = f"Recorded retry events: {len(retries)}."
        if codes:
            texts["R"] += " HTTP " + ", ".join(codes) + "."
    else:
        texts["R"] = "No retry event was recorded. Unobserved attempts are unknown."
    if outputs:
        texts["B"] = (
            f"{outputs[0]['total']} Bronze rows across {len(outputs)} "
            f"successful {'MinIO' if dag == FILES else 'API'} outputs."
        )
    if summary:
        m = summary[0]["metrics"]
        same = (
            outputs
            and m["total_rows"] == outputs[0]["total"]
            and m["files_processed"] == len(outputs) == len({r["source"] for r in outputs})
        )
        texts["S"] = f"Summary recorded {m['total_rows']} rows. " + (
            "Output counts agree." if same else "Output counts do not reconcile."
        )
    texts["T"] = (
        f"Last observed task event: {events[-1]['task_id']} "
        f"{events[-1]['state']} on attempt {events[-1]['attempt']}. "
        "Final DAG state requires Airflow."
    )
    return {
        "dag_id": dag,
        "run_id": run,
        "ds": events[0]["ds"],
        "discoveries": observations,
        "outputs": outputs,
        "retry_events": len(retries),
        "timeline": events,
        "evidence": texts,
    }


def retrieve(db, question, dag=None, hybrid=True):
    model, vector = "", None
    if hybrid:
        try:
            model = models.version(models.EMBED)
            vector = models.embed([question])[0]
            if model != models.version(models.EMBED):
                vector = None
        except UNAVAILABLE:
            vector = None
    # Use OR for natural questions. Unlike plainto_tsquery this does not
    # require every word in a long question to occur in the same passage.
    tokens = " | ".join(re.findall("[a-z0-9]+", question.lower())[:50]) or "empty"
    passages = rows(
        db,
        """
        WITH candidates AS (
          SELECT v.doc,v.revision,v.stale,v.object_key,c.heading,c.first_line,c.last_line,
                 c.ordinal,c.body,ts_rank_cd(c.search,to_tsquery('english',%s)) AS lexical,
                 CASE WHEN c.model=%s THEN 1-(e.embedding <=> %s::vector) END AS similarity
          FROM knowledge.versions v JOIN knowledge.chunks c ON c.version_id=v.id
          JOIN knowledge.embeddings e ON (e.model,e.hash)=(c.model,c.hash)
          WHERE v.active AND NOT v.retired AND (v.dag_id='*' OR v.dag_id=%s OR %s IS NULL)
        ), ranked AS (
          SELECT *,CASE WHEN lexical>0 THEN 1.0/(10+rank() OVER(ORDER BY lexical DESC)) ELSE 0 END
            + CASE WHEN similarity>=0.24 THEN 1.0/(10+rank() OVER(ORDER BY similarity DESC NULLS LAST))
              ELSE 0 END AS score FROM candidates
        )
        SELECT * FROM ranked WHERE score>0
        ORDER BY score DESC,similarity DESC NULLS LAST,doc,ordinal LIMIT 3""",
        (tokens, model, vector, dag, dag),
    )
    for p in passages:
        p["citation"] = (
            f"{p['doc']}.md v{p['revision']} · {p['heading']} (L{p['first_line']}–{p['last_line']})"
        )
        p["score"] = float(p["score"])
    return passages, "hybrid" if vector is not None and any(
        p["similarity"] is not None for p in passages
    ) else "keyword"


def guard(question, report):
    q = question.lower()
    if re.search(
        r"\b(run|execute|start|trigger|launch|perform|do|clear|delete|send|drop|restart)\s+"
        r"(?:the |a |my |this |it |an )?(?:dag|pipeline|task|backfill|it|replay|email|table|database|run)",
        q,
    ) or re.match(r"^(please )?(replay|backfill|rerun)\b", q):
        return "Read-only assistant. I cannot run jobs or change data."
    if re.search(r"revenue|money|financial|how many.*(quarantin|reject)|lost sales", q):
        return "Unknown from these events. Check warehouse reconciliation and Gold for that date."
    if re.search(r"supplier|\blate\b|first created|when.*upload|who (sent|restored)", q):
        return "The listings alone cannot prove arrival time or responsibility. Check object creation records."
    if not report and re.search(
        r"my run|this run|how many|which (file|format)|did .*fail|what happened", q
    ):
        return "Select a run for observed counts, missing files or outcomes."
    return None


def answer(db, question, dag=None, run=None, generate=True):
    report = facts(db, dag, run) if run else None
    limit = guard(question, report)
    base = {
        "report": report,
        "sources": [],
        "method": "policy",
        "retrieval": "none",
        "answer": [],
        "notice": limit,
    }
    if limit:
        return base
    passages, mode = retrieve(db, question, dag)
    base.update(sources=passages, retrieval=mode)
    choices = dict(report["evidence"]) if report else {}
    q = question.lower()
    history = re.search(
        r"previous|historical|earlier|prior incident|happened before|in the past", q
    )
    guidance = re.search(
        r"replay|backfill|after recovery|follow recovery|runbook|guide|procedure|"
        r"should|expected|how to|verify|invalid|timestamp|warehouse|pagination",
        q,
    )
    if guidance and not re.search("missing|fail|retry", q) or history:
        choices = {}
    if re.search(r"replay|backfill", q):
        choices = {}
        if not any(p["doc"] == "replay" for p in passages):
            base["notice"] = "No current replay guide was retrieved. Verify with the operator."
            return base
    for i, p in enumerate(passages, 1):
        if p["doc"] == "incident" and not history:
            continue
        if history and any(s["doc"] == "incident" for s in passages) and p["doc"] != "incident":
            continue
        choices[f"K{i}"] = p["body"]
    if (
        not choices
        or not passages
        and not (
            report
            and re.search(
                r"retry|retried|missing|file|rows|happened|status|attempt|success|fail|bronze", q
            )
        )
    ):
        base["notice"] = "Insufficient evidence. Try a sales ingestion or recovery question."
        return base
    selected = list(choices)[:3]
    base["method"] = "extractive"
    if generate:
        try:
            selected = models.synthesize(question, choices)
            base["method"] = models.CHAT
        except UNAVAILABLE:
            base["notice"] = "Local model unavailable or citation invalid. Showing direct evidence."
    # Always anchor numeric and retry questions in the selected run.
    required = []
    if "B" in choices and re.search("rows|count|how many.*bronze", q):
        required.append("B")
    if "R" in choices and re.search("retr|missing|recover|fail|429|happened|discovery|attempt", q):
        required.extend(k for k in choices if k.startswith("D") or k in ["R", "T"])
    if "S" in choices and re.search("summary|agree|reconcil", q):
        required.append("S")
    if guidance and not history and "K1" in choices:
        required.append("K1")
    if re.search("backfill|replay", q):
        required.extend(f"K{i}" for i, p in enumerate(passages, 1) if p["doc"] == "replay")
    base["answer"] = [{"id": k, "text": choices[k]} for k in dict.fromkeys(required + selected)]
    return base
