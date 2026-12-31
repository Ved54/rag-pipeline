"""Resolve a count to a specific observation before offering evidence to the model."""

import re

from pipelineiq.events import FILES, FORMATS

UNSUPPORTED = "unsupported"
NULL_FIELDS = {"null_timestamps": "null timestamps", "null_order_ids": "null order IDs"}


# Unrecognized filters should never turn into a whole-run measurement.
COUNT_WORDS = (
    frozenset(
        """
    a an the and are is was were be has have had what which why how many much did do does
    s i we me can you tell show give get see this that my our selected current latest
    in on from of at to for with into during across all whole entire overall combined
    run dag ingestion ingest pipeline sales orders minio api bronze output outputs
    actual actually observed recorded reached landed written processed ingested loaded
    produced delivered arrived came contributed contribute contain contained contains report
    reported write land reach load make made through there it after replay recovery
    rows row records record count counts total totals volume sum number data
    mapped summary agree reconcile reconciled match expected expect normally should versus vs
    discovery retry retries happen happened file files format formats input source
    null nulls missing empty blank timestamp timestamps time stamp stamps datetime datetimes
    order id ids excel txt pipe delimited
""".split()
    )
    | FORMATS
)


def formats(question):
    tokens = set(re.findall(r"[a-z0-9]+", question))
    found = tokens & FORMATS
    if "txt" in tokens or re.search(r"pipe[- ]delimited", question):
        found.add("psv")
    if "excel" in tokens:
        found.add("xlsx")
    return found


def requested_metric(q, measured):
    """Return a scoped evidence ID, an explicit refusal, or None for general routing."""
    q = q.replace("_", " ")
    # Questions about a delivery contract belong to the runbooks.
    if not measured and re.search(r"expect|should|normally|usual|contract", q):
        return None
    sources = formats(q)
    quantitative = re.search(r"how many|how often|how much|number of|counts?\b|total|volume", q)
    retry = re.search(r"\bretr(?:y|ies|ied)\b", q)
    row = re.search(r"\b(?:rows?|records?)\b", q)
    if retry and not row:
        if re.search(r"allowed|configured|maximum|limit|should|can .*retry|policy", q):
            return UNSUPPORTED if measured else None
        if (
            quantitative
            or re.search(r"http|code|cause|reason", q)
            or ("why" in q and "discovery" not in q)
        ):
            if sources or re.search(
                r"\b(per|by|only|task|mapped|first|last|after|before|[1-5]\d\d)\b", q
            ):
                return UNSUPPORTED
            return "R"
    nulls = re.search(r"\b(?:nulls?|missing|empty|blank)\b", q)
    if quantitative and not row and not nulls and re.search(r"\b(?:files?|outputs?|inputs?)\b", q):
        return UNSUPPORTED
    if not measured and not (quantitative and (nulls or sources)):
        return None
    if len(sources) > 1 or (retry and row and "why" not in q):
        return UNSUPPORTED
    if nulls:
        timestamp = bool(re.search(r"time ?stamps?|datetimes?", q))
        order_id = bool(re.search(r"order[ -]?ids?\b", q))
        if timestamp == order_id:
            return UNSUPPORTED
        key = "N_TIMESTAMPS" if timestamp else "N_ORDER_IDS"
    elif sources:
        key = "F"
    else:
        key = None

    words = set(re.findall(r"[a-z0-9]+", re.sub(r"\d{4}-\d{2}-\d{2}", "", q)))
    if words - COUNT_WORDS or (not sources and re.search(r"\b(?:file|format|input|source)\b", q)):
        return UNSUPPORTED
    if sources:
        return f"{key}_{next(iter(sources)).upper()}"
    return key


def scoped_evidence(report, key):
    """Use only latest, validated outputs after the shared reconciliation gate."""
    if key == "R":
        return report["evidence"]["R"]
    if key == UNSUPPORTED or report["reconciliation"]["total"] is None:
        return None
    outputs = report["outputs"]
    label = "MinIO" if report["dag_id"] == FILES else "API"
    suffix = key.split("_")[-1].lower()
    if suffix in FORMATS:
        outputs = [o for o in outputs if o["source"] == "minio_" + suffix]
        if len(outputs) != 1:
            return None
        label = f"{suffix.upper()} output"
        key = key.removesuffix("_" + suffix.upper())
    if key == "F":
        output = outputs[0]
        unit = "row" if output["rows"] == 1 else "rows"
        return f"{label} recorded {output['rows']} Bronze {unit} on attempt {output['attempt']}."
    field = "null_" + key.removeprefix("N_").lower()
    count = sum(o[field] for o in outputs)
    if suffix not in FORMATS:
        for e in report["timeline"]:
            if e["task_id"] == "summarize_ingestion" and e["state"] == "success" and e["current"]:
                if e["metrics"]["total_" + field] != count:
                    return None
    unit = "row" if count == 1 else "rows"
    return f"{label} recorded {count} {unit} with {NULL_FIELDS[field]}."
