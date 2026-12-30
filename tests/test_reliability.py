import csv
import json
from pathlib import Path

import pytest

from pipelineiq import events, models
from pipelineiq.evaluate import CASES, valid_answer
from pipelineiq.retrieval import answer, facts, rows
from pipelineiq.storage import digest, encode

FILES = json.loads(Path("fixtures/missing-psv.json").read_text())
API = json.loads(Path("fixtures/api-retry.json").read_text())


def load(db, run, items):
    with db.cursor() as cur:
        for item in items:
            event = item | {"run_id": run}
            events.insert(cur, event, digest(encode(event)))


@pytest.mark.parametrize("reverse", [True, False])
def test_conflicting_attempt(db, reverse):
    good = API[1]
    bad = good | {"metrics": good["metrics"] | {"row_count": 620}}
    pair = [good, bad]
    if reverse:
        pair.reverse()
    load(db, "trial", pair + pair)
    report = facts(db, events.API, "trial")
    assert report["reconciliation"]["status"] == "disputed"
    assert report["timeline"][0]["disputed"]
    assert len(report["timeline"][0]["alternatives"]) == 1
    assert not report["outputs"] and "B" not in report["evidence"]
    load(db, "trial", [good | {"attempt": 3}, bad])
    assert facts(db, events.API, "trial")["reconciliation"]["total"] == 62


@pytest.mark.parametrize("summary", [True, False])
@pytest.mark.parametrize("n", [28, 35])
def test_alias_with_or_without_summary(db, summary, n):
    alias = FILES[3] | {"map_index": 5, "metrics": FILES[3]["metrics"] | {"row_count": n}}
    load(db, "alias", (FILES if summary else FILES[:-1]) + [alias])
    assert not rows(db, "SELECT * FROM ops.run_outputs WHERE run_id='alias'")
    result = answer(db, "How many rows were observed?", events.FILES, "alias", False)
    assert result["report"]["reconciliation"]["status"] == "duplicate_destination"
    assert result["notice"] and not result["answer"]
    load(db, "alias", [alias | {"attempt": 2, "state": "failed", "metrics": {}}])
    assert facts(db, events.FILES, "alias")["reconciliation"]["total"] == 140


@pytest.mark.parametrize("generate", [True, False])
@pytest.mark.parametrize("event", [API[0], FILES[0]])
def test_missing_outputs(db, generate, event):
    load(db, "first-only", [event])
    for question in (
        "How many rows landed?",
        "How many rows were expected versus actually observed?",
    ):
        result = answer(db, question, event["dag_id"], "first-only", generate)
        assert valid_answer(
            {
                "answer_type": "unknown",
                "expected_text": "Unknown",
                "required_ids": "",
                "prohibited": "140|62",
            },
            result,
        )
        assert result["sources"] == []


@pytest.mark.parametrize("generate", [True, False])
@pytest.mark.parametrize(
    "question",
    [
        "How many rows in the API run?",
        "Why did API ingestion return 429?",
        "How many rows were written on 2025-09-17?",
    ],
)
def test_wrong_scope(db, question, generate):
    result = answer(db, question, *CASES["files"], generate)
    assert result["answer_type"] == "scope_mismatch" and not result["report"]
    assert result["notice"] and not result["answer"] and not result["sources"]


@pytest.mark.parametrize("scope", ["api", "files"])
def test_mixed_question(db, scope):
    result = answer(
        db, "How many rows should I see versus how many rows actually landed?", *CASES[scope], False
    )
    assert result["answer_type"] == "comparison"
    assert [a["kind"] for a in result["answer"]] == ["Observed", "Expected"]
    assert str(result["report"]["ds"]) in result["answer"][0]["text"]


def test_contradiction_fails(db):
    case = next(csv.DictReader(Path("incident-eval.csv").read_text().splitlines()))
    result = answer(db, case["question"], *CASES["files"], False)
    assert valid_answer(case, result)
    result["answer"][0]["text"] += " Another 620 rows were the actual total."
    assert not valid_answer(case, result)


def test_unavailable_generation_keeps_warning(db, monkeypatch):
    def offline(*args):
        raise RuntimeError("offline")

    monkeypatch.setattr(models, "version", offline)
    load(
        db,
        "mismatch",
        FILES[:-1] + [FILES[-1] | {"metrics": FILES[-1]["metrics"] | {"total_rows": 400}}],
    )
    for q in ("What happened?", "How many rows landed?"):
        result = answer(db, q, events.FILES, "mismatch")
        assert result["report"]["warning"]
        assert result["report"]["reconciliation"]["total"] is None
        assert "B" not in result["report"]["evidence"]


@pytest.mark.parametrize(
    "q,scope,doc",
    [
        ("How can I clear tasks after checking the inputs?", "files", "replay"),
        ("Should I validate a page total?", "api", "api"),
    ],
)
def test_advice_is_not_execution_or_measurement(db, q, scope, doc):
    result = answer(db, q, *CASES[scope], False)
    assert result["answer_type"] == "evidence"
    assert any(source["doc"] == doc for source in result["sources"])
    assert all(a["kind"] != "Observed" for a in result["answer"])


def test_conflicting_date_same_identity(db):
    event = API[1]
    alt = event | {
        "ds": "2025-06-03",
        "metrics": event["metrics"]
        | {"output_uri": event["metrics"]["output_uri"].replace("2025-06-02", "2025-06-03")},
    }
    load(db, "dates", [event, alt])
    assert facts(db, events.API, "dates")["reconciliation"]["status"] == "disputed"


def test_legacy_invalid_measurement(db):
    from psycopg2.extras import Json

    e = API[1] | {"run_id": "legacy"}
    with db.cursor() as cur:
        cur.execute(
            """INSERT INTO ops.events VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
            [e[c] for c in events.COLUMNS[:-1]]
            + [Json(e["metrics"] | {"null_timestamps": 4000}), "old"],
        )
    report = facts(db, events.API, "legacy")
    assert report["reconciliation"]["status"] == "invalid_counters"
    assert report["warning"] and not report["outputs"]


def test_replay_count_and_comparison(db):
    result = answer(db, "How many rows landed after replay?", *CASES["files"], False)
    assert result["answer_type"] == "observation"
    assert result["answer"][0]["id"] == "B"
    result = answer(db, "Show expected vs actual row counts", *CASES["files"], False)
    assert result["answer_type"] == "comparison"
