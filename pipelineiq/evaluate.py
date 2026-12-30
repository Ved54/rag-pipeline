"""Run on the checked-in examples. Grade the visible answer, not hidden context."""

import csv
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


def evaluate(db):
    print(models.version(models.EMBED), models.version(models.CHAT), flush=True)
    queries = list(csv.DictReader(Path("incident-eval.csv").read_text().splitlines()))
    scores = []
    for case in queries:
        dag, run = CASES[case["scope"]]
        question, heading = case["question"], case["required_heading"]
        result = answer(db, question, dag, run)
        text = " ".join([a["text"] for a in result["answer"]] + [result["notice"] or ""])
        hits = []
        if heading:
            baseline, _ = retrieve(db, question, dag, False)
            for passages in (baseline, result["sources"]):
                hits.append(heading in [p["heading"] for p in passages])
        ok = case["expected_text"].casefold() in text.casefold()
        cited = [
            result["sources"][int(a["id"][1:]) - 1]
            for a in result["answer"]
            if a["id"].startswith("K")
        ]
        supported = all(
            a["text"]
            == (
                result["sources"][int(a["id"][1:]) - 1]["body"]
                if a["id"].startswith("K")
                else result["report"]["evidence"][a["id"]]
            )
            for a in result["answer"]
        )
        scores.append((hits, ok, supported, result["method"]))
        print(
            case["id"],
            hits,
            ok,
            supported,
            result["method"],
            [p["heading"] for p in cited],
            "" if ok else text[:450],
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
    )
    if not scores or any(not ok for _, ok, _, _ in scores):
        raise SystemExit("Expected answer text missing")
    if not tested or any(not hybrid for _, hybrid in tested):
        raise SystemExit("Expected heading missing from hybrid top three")
    if any(not s or m == "extractive" for _, _, s, m in scores):
        raise SystemExit("Citation or model failure")


if __name__ == "__main__":
    with closing(psycopg2.connect("")) as db:
        db.set_session(readonly=True)
        evaluate(db)
