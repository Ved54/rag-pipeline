"""Score facts from fixture files, retrieval and optional model selection separately."""

import csv
import json
import re
from contextlib import closing
from pathlib import Path

import psycopg2

from pipelineiq import models
from pipelineiq.events import API, FILES
from pipelineiq.retrieval import answer, retrieve

CASES = {
    "files": (FILES, "manual__2026-12-24T13:44:55.254670+00:00"),
    "api": (API, "fixture__api_retry"),
    "none": (None, None),
}


def fixture_counts(scope):
    name = "missing-psv" if scope == "files" else "api-retry"
    events = json.loads(Path(f"fixtures/{name}.json").read_text())
    destinations = {}
    retry_count = sum(e["state"] == "retry" for e in events)
    for e in events:
        m = e["metrics"]
        if "output_uri" in m:
            if m["output_uri"] in destinations:
                raise ValueError("Ambiguous evaluation fixture")
            destinations[m["output_uri"]] = m
    return list(destinations.values()), retry_count


def valid_answer(case, result):
    visible = " ".join([a["text"] for a in result["answer"]] + [result["notice"] or ""]).casefold()
    ids = {a["id"] for a in result["answer"]}
    if (
        result["answer_type"] != case["answer_type"]
        or case["expected_text"].casefold() not in visible
        or not set(filter(None, case["required_ids"].split("|"))) <= ids
        or any(word.casefold() in visible for word in case["prohibited"].split("|") if word)
    ):
        return False
    if case["answer_type"] in {"unknown", "scope_mismatch", "policy"}:
        return bool(result["notice"]) and not ids
    outputs, retries = fixture_counts(case["scope"])
    total = sum(m["row_count"] for m in outputs)
    claims = re.findall(
        r"\b(?:recorded )?retr(?:y|ies)(?: events?| count)?\s*(?:is|was|were|:|=)\s*([\d,]+)",
        visible,
    )
    claims += re.findall(r"\b([\d,]+)\s+(?:recorded )?retr(?:y|ies)\b", visible)
    if ("R" in ids and not claims) or any(int(n.replace(",", "")) != retries for n in claims):
        return False
    if result["report"].get("retry_events") != retries:
        return False
    target = total
    for key in ids:
        if key.startswith(("F_", "N_")):
            if ids != {key}:
                return False
            source = key.split("_")[-1].lower()
            if source not in {"timestamps", "ids"}:
                outputs = [m for m in outputs if m["source_system"] == "minio_" + source]
                if len(outputs) != 1:
                    return False
            field = "row_count"
            if key.startswith("N_"):
                field = "null_timestamps" if "TIMESTAMPS" in key else "null_order_ids"
            target = sum(m[field] for m in outputs)
    if result["report"]["reconciliation"]["total"] != total:
        return False
    # Reject extra contradictory claims, including in otherwise fluent prose.
    numbers = re.findall(
        r"\b([\d,]+)\s+(?:(?:bronze|api|minio|successful|distinct)\s+)?(?:rows?|records?)\b",
        visible,
    )
    numbers += re.findall(
        r"\b(?:row count|rows observed|total rows|total)\s*(?:is|was|:|=)\s*([\d,]+)", visible
    )
    if any(int(n.replace(",", "")) != target for n in numbers):
        return False
    return "B" not in ids or f"{total} bronze rows" in visible


def grounded(result):
    for item in result["answer"]:
        key = item["id"]
        if key.startswith("K"):
            p = result["sources"][int(key[1:]) - 1]
            lines = Path("knowledge", p["doc"] + ".md").read_text().splitlines()
            passage = " ".join(" ".join(lines[p["first_line"] - 1 : p["last_line"]]).split())
            if item["text"] != p["body"] or p["body"] not in passage:
                return False
        elif item["text"] != result["report"]["evidence"][key]:
            return False
    return True


def selected_headings(result):
    return [
        result["sources"][int(key[1:]) - 1]["heading"]
        for key in result["selected_ids"]
        if key.startswith("K")
    ]


def compare_selection(db, source):
    # Freeze the prompts. Score selections before
    # required evidence is appended. A policy response is a selection miss.
    print("Selection comparison", source, flush=True)
    queries = list(csv.DictReader(Path(source).read_text().splitlines()))
    for generate in [False, True]:
        hits = correct = chosen = 0
        misses = []
        for case in queries:
            result = answer(db, case["question"], *CASES[case["scope"]], generate)
            if generate and result["method"] == "extractive":
                raise SystemExit("Model unavailable during selection test")
            selected = selected_headings(result)
            matched = sum(h.startswith(case["heading_prefix"]) for h in selected)
            correct += matched
            chosen += len(selected)
            hits += int(matched > 0)
            if not matched:
                misses.append(case["question"])
        print(
            "Qwen" if generate else "Direct extraction",
            "expected passage selected:",
            hits,
            "/",
            len(queries),
            "target passages / selected passages:",
            correct,
            "/",
            chosen,
            "misses:",
            misses,
            flush=True,
        )


def evaluate(db):
    print(models.version(models.EMBED), models.version(models.CHAT), flush=True)
    queries = list(csv.DictReader(Path("incident-eval.csv").read_text().splitlines()))
    scores = []
    for case in queries:
        dag, run = CASES[case["scope"]]
        q, heading = case["question"], case["required_heading"]
        result = answer(db, q, dag, run)
        hits = []
        if heading:
            for hybrid in (False, True):
                passages, _ = retrieve(db, q, dag, hybrid)
                hits.append(heading in [p["heading"] for p in passages])
        valid = valid_answer(case, result)
        supported = grounded(result)
        scores.append((hits, valid, supported, result["method"]))
        print(
            case["id"],
            hits,
            valid,
            supported,
            result["method"],
            selected_headings(result),
            "" if valid else result["answer"],
            flush=True,
        )
    tested = [h for h, _, _, _ in scores if h]
    print(
        "keyword/hybrid hit@3:",
        sum(a for a, b in tested),
        sum(b for a, b in tested),
        "/",
        len(tested),
    )
    print("answer checks:", sum(ok for _, ok, _, _ in scores), "/", len(scores))
    generated = [(s, m) for _, _, s, m in scores if m != "policy"]
    print(
        "verbatim citations:",
        sum(s for s, _ in generated),
        "/",
        len(generated),
        "model calls:",
        sum(m == models.CHAT for _, m in generated),
        flush=True,
    )
    if not scores or any(not ok for _, ok, _, _ in scores):
        raise SystemExit("Answer type, required or prohibited fact failure")
    if not tested or any(not hybrid for _, hybrid in tested):
        raise SystemExit("Expected heading missing from hybrid top three")
    if any(not s or m == "extractive" for _, _, s, m in scores):
        raise SystemExit("Citation or model failure")
    compare_selection(db, "tests/selection.csv")
    compare_selection(db, "tests/holdout.csv")
    compare_selection(db, "tests/review_v2.csv")


if __name__ == "__main__":
    with closing(psycopg2.connect("")) as db:
        db.set_session(readonly=True)
        evaluate(db)
