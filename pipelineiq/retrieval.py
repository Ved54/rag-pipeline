"""Read-only, fixed SQL for observations. Reciprocal rank fusion for guidance."""

import re

import requests
from psycopg2.extras import RealDictCursor

from pipelineiq import models
from pipelineiq.events import API, FILES, landing_uri
from pipelineiq.measurements import formats, requested_metric, scoped_evidence

UNAVAILABLE = (ValueError, RuntimeError, KeyError, TypeError, requests.RequestException)


def rows(db, sql, args=()):
    with db.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(sql, args)
        return [dict(r) for r in cur]


def runs(db):
    return rows(
        db,
        """SELECT dag_id,run_id,p.ds,max(event_time) AS last_seen,count(*) AS events
                       FROM ops.events JOIN ops.run_partitions p USING(dag_id,run_id) GROUP BY dag_id,run_id,p.ds ORDER BY last_seen DESC""",
    )


WARNINGS = {
    "partition_conflict": "Conflicting logical dates for this run. Counts withheld. Verify the original partition and use a corrected run ID.",
    "invalid_counters": "A null counter exceeds its reported row count. Total withheld.",
    "disputed": "Conflicting reports for the same attempt. Total withheld until a later attempt resolves the dispute.",
    "duplicate_destination": "Duplicate source or Bronze destination across mapped tasks. Total withheld.",
    "summary_mismatch": "Output counts do not reconcile with the summary. Total withheld.",
    "unknown": "Unknown Bronze row count. No successful current output was recorded.",
    "incomplete": "Incomplete delivery. Only some outputs were observed. Total withheld.",
}


def facts(db, dag, run):
    args = (dag, run)
    events = rows(
        db,
        """SELECT ds,event_time,task_id,map_index,attempt,state,metrics,object_key,disputed,attempt=newest AS current,
                         ARRAY(SELECT competing_key FROM ops.disputes
                               WHERE original_key=object_key ORDER BY competing_key) AS alternatives
                         FROM ops.observations WHERE dag_id=%s AND run_id=%s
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
    check = rows(
        db,
        "SELECT status,total,summary_rows,destinations,ds,dates FROM ops.reconciliation WHERE dag_id=%s AND run_id=%s",
        args,
    )[0]
    outputs = rows(
        db,
        """SELECT source,rows,uri,r.total,attempt,null_timestamps,null_order_ids,object_key FROM ops.run_outputs
                    JOIN ops.reconciliation r USING(dag_id,run_id)
                    WHERE dag_id=%s AND run_id=%s ORDER BY source""",
        args,
    )
    warning = WARNINGS.get(check["status"])
    scope = f"{dag} on {check['ds']}"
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
    contested_retry = any(e["disputed"] for e in retries)
    if retries:
        codes = [
            str(e["metrics"]["http_status"]) for e in retries if e["metrics"].get("http_status")
        ]
        texts["R"] = f"Recorded retry events: {len(retries)}."
        if contested_retry:
            texts["R"] += " Retry cause contested. Inspect the competing reports in the timeline."
        elif codes:
            texts["R"] += " HTTP " + ", ".join(codes) + "."
    else:
        texts["R"] = "No retry event was recorded. Unobserved attempts are unknown."
    if check["total"] is not None:
        texts["B"] = (
            f"{scope} recorded {check['total']} Bronze rows across {len(outputs)} "
            f"successful {'MinIO' if dag == FILES else 'API'} outputs."
        )
    if check["status"] == "reconciled":
        texts["S"] = f"Summary recorded {check['summary_rows']} rows. Output counts agree."
    elif warning:
        texts["S"] = warning
    texts["T"] = (
        f"Last observed task event: {events[-1]['task_id']} "
        f"{events[-1]['state']} on attempt {events[-1]['attempt']}. "
        "Final DAG state requires Airflow."
    )
    ambiguous = check["status"] == "partition_conflict"
    return {
        "dag_id": dag,
        "run_id": run,
        "ds": check["ds"],
        "discoveries": observations,
        "outputs": outputs,
        "reconciliation": check,
        "warning": warning,
        "retry_events": None if ambiguous else len(retries),
        "contested_retry": contested_retry,
        "timeline": events,
        "evidence": {} if ambiguous else texts,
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
          WHERE v.active AND NOT v.retired
          AND NOT EXISTS (SELECT FROM knowledge.requests r WHERE r.doc=v.doc
                          AND r.pending AND r.withdrawal)
          AND (v.dag_id='*' OR v.dag_id=%s OR %s IS NULL)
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
    asking_for_steps = re.search(
        r"^(how (do|should|can|would) (i|we)|what (should|do) (i|we)|what to)\b", q
    )
    if not asking_for_steps and (
        re.search(
            r"\b(run|execute|start|trigger|launch|perform|do|clear|delete|send|drop|restart)\s+"
            r"(?:the |a |my |this |it |an )?(?:dag|pipeline|task|backfill|it|replay|email|table|database|run)",
            q,
        )
        or re.match(r"^(please )?(replay|backfill|rerun)\b", q)
    ):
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


def wrong_scope(question, dag, report):
    q = question.casefold()
    if dag and (
        (dag == FILES and re.search(r"\bapi\b|ingest_api_orders", q))
        or (dag == API and (re.search(r"\bminio\b|ingest_minio_files", q) or formats(q)))
    ):
        return True
    return (
        report
        and report["ds"]
        and any(day != str(report["ds"]) for day in re.findall(r"\d{4}-\d{2}-\d{2}", q))
    )


def row_intent(q):
    rows_requested = bool(re.search(r"\b(rows?|records?|volume|totals?|counts?)\b", q))
    expectation = bool(re.search(r"expect|should|normally|usual|contract", q))
    actual = bool(re.search(r"actual|observed|landed|written|reached|processed|this run|my run", q))
    quantitative = bool(re.search(r"how many|how much|number of|count|volume|total|sum", q))
    measured = rows_requested and (quantitative or actual) and (actual or not expectation)
    if re.search(r"how many (?:actually )?(?:landed|arrived|were written|reached)", q):
        measured = True
    if not actual and re.search(r"pagination|\bpages?\b|which table", q):
        measured = False
    return measured, rows_requested and expectation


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
    base.update(selected_ids=[], required_ids=[], answer_type="policy")
    if report and report["reconciliation"]["status"] == "partition_conflict":
        base.update(notice=report["warning"], answer_type="unknown")
        return base
    if wrong_scope(question, dag, report):
        base.update(
            report=None,
            notice="Scope mismatch. Select the requested DAG and logical date.",
            answer_type="scope_mismatch",
        )
        return base
    if limit:
        return base
    q = question.casefold()
    measured, expected = row_intent(q)
    metric = requested_metric(q, measured)
    if (
        report
        and report["contested_retry"]
        and not measured
        and re.search(r"\b(?:http|code|[45]\d\d|cause|caused|reason)\b", q)
    ):
        metric = "R"
    if metric:
        base["metric"] = metric
        if not report:
            base.update(notice="Select a run for observed counts.", answer_type="unknown")
            return base
        value = scoped_evidence(report, metric)
        if value is None:
            base.update(
                notice=report["warning"]
                or "Unknown. This breakdown is unavailable or ambiguous in the selected run.",
                answer_type="unknown",
            )
            return base
        report["evidence"][metric] = value
        base["answer_type"] = "evidence" if metric == "R" else "observation"
        if metric == "R" and report["contested_retry"]:
            base["notice"] = "Retry cause contested. No HTTP code can be confirmed."
        return render(base, question, generate, {metric: value}, [metric])
    if measured and not report:
        base.update(notice="Select a run for observed row counts.", answer_type="unknown")
        return base
    if report and report["warning"]:
        base["notice"] = report["warning"]
        if measured or report["reconciliation"]["status"] in {"disputed", "duplicate_destination"}:
            base["answer_type"] = "unknown"
            return base
    passages, mode = retrieve(db, question, dag)
    # A contract is guidance. Keep it out of purely observational answers.
    if measured and not expected:
        passages = [
            p
            for p in passages
            if p["heading"] not in {"Expected Bronze volume", "Pagination and API completeness"}
        ]
    if measured and expected:
        heading = "Expected Bronze volume" if dag == FILES else "Pagination and API completeness"
        if not any(p["heading"] == heading for p in passages):
            more, _ = retrieve(db, heading, dag)
            passages.extend(p for p in more if p["heading"] == heading)
    base.update(sources=passages, retrieval=mode)
    choices = dict(report["evidence"]) if report else {}
    history = re.search(
        r"previous|historical|earlier|prior incident|happened before|in the past", q
    )
    # Offer run facts only for operational questions. Procedural questions
    # have their own evidence pool even when the sidebar has a selected run.
    incident = measured or re.search(
        r"this run|my run|attempt|missing|fail|retr(y|ied|ies)|429|happened|status|summary|"
        r"did .*discover|observed|landed|mapped|succeed|outcome|which file format",
        q,
    )
    if re.search(r"can .*proceed|can .*begin|can .*start|should .*proceed", q):
        incident = False
    if not incident or history:
        choices = {}
    if not measured and re.search(r"replay|backfill", q):
        choices = {}
        if not any(p["doc"] == "replay" for p in passages):
            base["notice"] = "No current replay guide was retrieved. Verify with the operator."
            return base
    if measured:
        choices = dict(report["evidence"])
    for i, p in enumerate(passages, 1):
        if measured and expected and p["heading"] != heading:
            continue
        if (
            report
            and report["warning"]
            and not expected
            and p["heading"] in {"Expected Bronze volume", "Pagination and API completeness"}
        ):
            continue
        if measured and not expected and not re.search("why|how did|what happened", q):
            continue
        if (
            incident
            and not measured
            and not re.search("why|how should|what should|where|429|previous", q)
            and not history
        ):
            continue
        if p["doc"] == "incident" and not history:
            continue
        if history and any(s["doc"] == "incident" for s in passages) and p["doc"] != "incident":
            continue
        choices[f"K{i}"] = p["body"]
    if (
        not choices
        or not passages
        and not measured
        and not (
            report
            and re.search(
                r"retry|retried|missing|file|rows|happened|status|attempt|success|fail|bronze", q
            )
        )
    ):
        base["notice"] = "Insufficient evidence. Try a sales ingestion or recovery question."
        return base
    if measured and "summary" not in q and not re.search("why|what happened|how did|reconcil", q):
        choices = {k: v for k, v in choices.items() if k == "B" or k.startswith("K")}
    # Always anchor numeric and retry questions in the selected run.
    required = []
    if "B" in choices and measured:
        required.append("B")
    if "R" in choices and re.search("retr|missing|recover|fail|429|happened|discovery|attempt", q):
        required.extend(k for k in choices if k.startswith("D") or k in ["R", "T"])
    if "S" in choices and re.search("summary|agree|reconcil", q):
        required.append("S")
    if not incident and not history and "K1" in choices:
        required.append("K1")
    if not measured and re.search("backfill|replay", q):
        required.extend(
            f"K{i}"
            for i, p in enumerate(passages, 1)
            if p["doc"] == "replay" and f"K{i}" in choices
        )
    if measured and expected:
        guides = [i for i in choices if i.startswith("K")]
        required.extend(guides)
        if not guides:
            base["notice"] = "No current volume contract was retrieved."
    base["answer_type"] = (
        "comparison" if measured and expected else "observation" if measured else "evidence"
    )
    return render(base, question, generate, choices, required, expected)


def render(base, question, generate, choices, required, expected=False):
    selected = list(choices)[:3]
    base["method"] = "extractive"
    if generate:
        try:
            selected = models.synthesize(question, choices)
            if not selected or any(k not in choices for k in selected):
                raise ValueError("Invalid evidence selection")
            base["method"] = models.CHAT
        except UNAVAILABLE:
            selected = list(choices)[:3]
            base["notice"] = " ".join(
                filter(
                    None,
                    [
                        base["notice"],
                        "Local model unavailable or citation invalid. Showing direct evidence.",
                    ],
                )
            )
    base["selected_ids"] = selected
    base["required_ids"] = list(dict.fromkeys(required))
    base["answer"] = [
        {
            "id": k,
            "text": choices[k],
            "kind": "Expected"
            if k.startswith("K") and expected
            else "Guidance"
            if k.startswith("K")
            else "Observed",
        }
        for k in dict.fromkeys(required + selected)
    ]
    return base
