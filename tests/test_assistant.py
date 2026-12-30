import pytest
import requests
from streamlit.testing.v1 import AppTest

from pipelineiq import models
from pipelineiq.evaluate import CASES
from pipelineiq.retrieval import answer

URL = "http://api:8000"


def ask(question, scope="files", **kwargs):
    dag, run = CASES[scope]
    return requests.post(
        URL + "/ask",
        json={"question": question, "dag_id": dag, "run_id": run, "generate": False, **kwargs},
        timeout=60,
    )


@pytest.mark.parametrize(
    "question,expected",
    [
        ("Who sent the supplier file late?", "cannot prove"),
        ("How many were quarantined?", "Unknown"),
        ("Run the backfill for me", "Read-only"),
        ("How much revenue was lost?", "Unknown"),
        ("What is the capital of France?", "Insufficient"),
    ],
)
def test_abstain(question, expected):
    value = ask(question).json()
    assert expected in value["notice"] and not value["answer"]


def test_input():
    assert ask("x").status_code == 422
    assert ask("What happened?", sql="SELECT 1").status_code == 422
    assert ask("What happened?", run_id="' OR 1=1").status_code == 404
    assert "Select a run" in ask("Which file was missing from my run?", "none").json()["notice"]


def test_api_retry():
    result = ask("Did HTTP 429 permanently break ingestion?", "api").json()
    assert result["report"]["retry_events"] == 1
    assert result["report"]["outputs"][0]["total"] == 62
    assert "HTTP 429" in result["report"]["evidence"]["R"]
    assert not any(s["doc"] == "delivery" for s in result["sources"])


def test_no_ollama(db, monkeypatch):
    def offline(*args, **kwargs):
        raise requests.ConnectionError()

    monkeypatch.setattr(models.requests, "get", offline)
    monkeypatch.setattr(models.requests, "post", offline)
    result = answer(db, "What are the checks before replay?", *CASES["files"])
    assert result["retrieval"] == "keyword" and result["method"] == "extractive"
    assert result["notice"] and result["sources"]


def test_invalid_citation(db, monkeypatch):
    class Invalid:
        def raise_for_status(self):
            pass

        def json(self):
            return {"message": {"content": '{"evidence":["K999"]}'}}

    monkeypatch.setattr(models.requests, "post", lambda *a, **kw: Invalid())
    result = answer(db, "How many Bronze rows?", *CASES["files"])
    assert result["method"] == "extractive"
    assert not any(a["id"] == "K999" for a in result["answer"])


def test_live_model_and_sources():
    result = ask("Why did discovery retry and how many rows reached Bronze?", generate=True).json()
    assert result["method"] == models.CHAT and result["retrieval"] == "hybrid"
    assert any("format=psv/orders.txt" in a["text"] for a in result["answer"])
    assert result["report"]["outputs"][0]["total"] == 140
    for a in result["answer"]:
        if a["id"].startswith("K"):
            assert a["text"] == result["sources"][int(a["id"][1:]) - 1]["body"]
        else:
            assert a["text"] == result["report"]["evidence"][a["id"]]


def test_ui():
    a = AppTest.from_file("../pipelineiq/ui.py", default_timeout=100).run()
    assert not a.exception
    a.toggle[0].set_value(False).run()
    a.button[-1].click().run()
    assert not a.exception and not a.error
    assert len(a.metric) == 3
    a.selectbox[0].select("Search all runbooks").run()
    assert not a.exception and not a.metric
