import json
import math
from pathlib import Path

import pytest

from pipelineiq import events, knowledge, models, storage
from pipelineiq.evaluate import CASES
from pipelineiq.retrieval import answer, facts, retrieve, rows

TRACE = json.loads(Path("fixtures/missing-psv.json").read_text())


@pytest.mark.parametrize(
    "patch",
    [
        {"ds": "bad"},
        {"task_id": "bad"},
        {"event_time": "2026-01-01"},
        {"dag_id": "other"},
        {"attempt": True},
        {"attempt": 0},
        {"map_index": 1},
        {"run_id": "unsafe\n"},
        {"metrics": {"expected": ["psv"], "observed": []}},
        {"metrics": {"message": "credential"}},
        {"state": "invalid"},
        {"order": "raw payload"},
    ],
)
def test_reject_event(patch):
    with pytest.raises(ValueError):
        events.validate(TRACE[0] | patch)


def test_replay_and_out_of_order(db):
    with db.cursor() as cur:
        for i, e in enumerate(reversed(TRACE)):
            item = e | {"run_id": "test_replay"}
            assert events.insert(cur, item, str(i)) == "inserted"
            assert events.insert(cur, item, str(i)) == "unchanged"
        f = facts(db, events.FILES, "test_replay")
        assert [d["missing"] for d in f["discoveries"]] == [["psv"], []]
        assert len(f["timeline"]) == 9 and f["outputs"][0]["total"] == 140
        assert "agree" in f["evidence"]["S"]
        failure = TRACE[3] | {
            "run_id": "test_replay",
            "attempt": 2,
            "state": "failed",
            "metrics": {},
        }
        assert events.insert(cur, failure, "failed") == "inserted"
        f = facts(db, events.FILES, "test_replay")
        assert sum(item["rows"] for item in f["outputs"]) == 112
        assert f["outputs"][0]["total"] is None
        assert "B" not in f["evidence"]
        assert "do not reconcile" in f["evidence"]["S"]
        assert events.insert(cur, item | {"ds": "2025-08-04", "attempt": 3}, "k") == "rejected"
        f = facts(db, events.FILES, "test_replay")
        assert f["reconciliation"]["status"] == "partition_conflict"
        assert f["ds"] is None and not f["outputs"] and not f["evidence"]


def test_incomplete_discovery_does_not_invent_rows(db):
    with db.cursor() as cur:
        events.insert(cur, TRACE[0] | {"run_id": "partial"}, "partial")
    f = facts(db, events.FILES, "partial")
    assert not f["outputs"] and "B" not in f["evidence"]
    assert "unknown" in f["evidence"]["R"]


@pytest.mark.parametrize(
    "body",
    [
        "",
        "no heading",
        "## empty",
        "## h\npassword = fake",
        "## h\nuser@example.org",
        "## h\nraw_record data",
        "## h\nBearer token",
        "## h\n" + "a" * 140,
    ],
)
def test_bad_document(body):
    header = Path("knowledge/replay.md").read_text().splitlines()[0]
    with pytest.raises(ValueError):
        knowledge.parse("replay", header + "\n" + body)


def test_split_and_lineage():
    parts = list(knowledge.chunks("## Runbook\n" + "step " * 220 + "\n## Next\nNext task"))
    assert len(parts) == 4 and all(len(p[-1]) <= 400 for p in parts)
    assert parts[-1] == ("Next", 5, 5, "Next task")
    assert sum(p[-1].count("step") for p in parts) == 220


@pytest.mark.parametrize(
    "v", [[], [[1.0] * 383], [[math.nan] * 384], [[0] * 384], [[math.inf] * 384]]
)
def test_invalid_embedding(v):
    with pytest.raises(ValueError):
        models.validate(v, 1)


def test_revision_cache_atomicity_retirement(db, monkeypatch):
    model = models.version(models.EMBED)
    doc = knowledge.parse("replay", Path("knowledge/replay.md").read_text())
    doc.update(doc="test-revision", body="## One\nStart unique.\n## Two\nNext unique.")

    def publish():
        return knowledge.publish(cur, doc, storage.digest(storage.encode(doc)), model)

    with db.cursor() as cur:
        assert publish() == {"published": 1, "embedded": 2, "reused": 0}
        assert publish() == {"unchanged": 1}
        doc.update(revision=2, body=doc["body"].replace("Next", "Finish"))
        assert publish() == {"published": 1, "embedded": 1, "reused": 1}
        doc["body"] += " change"
        assert publish() == {"rejected": 1}
        doc["revision"] = 3
        cur.execute("SAVEPOINT before_failure")
        original = models.embed

        def partial(texts):
            return []

        monkeypatch.setattr(models, "embed", partial)
        with pytest.raises(ValueError):
            publish()
        cur.execute("ROLLBACK TO SAVEPOINT before_failure")
        cur.execute(
            "SELECT revision,stale FROM knowledge.versions WHERE doc='test-revision' AND active"
        )
        assert cur.fetchall() == [(2, True)]
        monkeypatch.setattr(models, "embed", original)
        doc.update(body="", retired=True)
        assert publish()["retired"] == 1
        assert publish() == {"unchanged": 1}
        doc.update(revision=2)
        assert publish() == {"rejected": 1}
        assert not any(p["doc"] == "test-revision" for p in retrieve(db, "Finish unique")[0])


def test_refresh_guide_then_retire(db):
    doc = knowledge.parse("replay", Path("knowledge/replay.md").read_text())
    model = models.version(models.EMBED)
    with db.cursor() as cur:
        doc.update(revision=2, body=doc["body"].replace("1. Check", "1. Verify approvals. Check"))
        assert knowledge.publish(cur, doc, "v2", model)["embedded"] == 1
        result = answer(db, "Check before a replay?", *CASES["files"], False)
        assert any("Verify approvals" in a["text"] for a in result["answer"])
        assert all(s["revision"] == 2 for s in result["sources"] if s["doc"] == "replay")
        doc.update(revision=3, body="", retired=True)
        knowledge.publish(cur, doc, "v3", model)
        result = answer(db, "Check before a replay?", *CASES["files"], False)
        assert "No current" in result["notice"]


def test_snapshot_integrity():
    s3 = storage.client()
    key = events.snapshot()
    assert key == events.snapshot()
    keys = storage.get(s3, key)
    assert len(keys) >= 11
    assert all(events.validate(storage.get(s3, k)) for k in keys)


def test_read_only_actual_permissions():
    import os
    from contextlib import closing

    import psycopg2

    with closing(
        psycopg2.connect("", user="iq_reader", password=os.environ["READER_PASSWORD"])
    ) as db:
        db.set_session(readonly=False)
        assert rows(db, "SELECT count(*) AS n FROM ops.events")[0]["n"] >= 11
        with pytest.raises(psycopg2.errors.InsufficientPrivilege):
            rows(db, "DELETE FROM ops.events WHERE false")


def test_corrupt_snapshot_rejected():
    import io

    class Corrupt:
        def get_object(self, **kwargs):
            return {"Body": io.BytesIO(b"{}")}

    with pytest.raises(ValueError, match="checksum"):
        storage.get(Corrupt(), "documents/incorrect.json")


def test_invalid_snapshot_quarantine(tmp_path, monkeypatch, db):
    good = Path("fixtures/api-retry.json").read_text()
    monkeypatch.chdir(tmp_path)
    root = tmp_path / "fixtures"
    root.mkdir()
    (root / "good.json").write_text(good)
    (root / "broken.json").write_text("bad")
    for _ in range(2):
        key, batch = events.snapshot(with_batch=True)
        assert len(storage.get(storage.client(), key)) == 2
        assert rows(
            db, "SELECT source,reason FROM audit.rejects WHERE ingestion_id=%s", (batch,)
        ) == [{"source": "fixtures/file-1", "reason": "invalid_event_file"}], (
            "batch rejection missing"
        )
        assert rows(db, "SELECT status,counters FROM audit.ingestions WHERE id=%s", (batch,)) == [
            {"status": "partial", "counters": {"files": 2, "objects": 2, "rejected": 1}}
        ]


API_SUCCESS = json.loads(Path("fixtures/api-retry.json").read_text())[1]


@pytest.mark.parametrize("event", [API_SUCCESS, TRACE[3], TRACE[-1]])
@pytest.mark.parametrize("value", [-1, True, 2**31, 1.25])
def test_counter_bounds(event, value):
    for key, old in event["metrics"].items():
        if type(old) is int:
            with pytest.raises(ValueError):
                events.validate(event | {"metrics": event["metrics"] | {key: value}})


@pytest.mark.parametrize("event", [API_SUCCESS, TRACE[3], TRACE[-1]])
def test_null_counts(event):
    summary = event["task_id"] == "summarize_ingestion"
    total = "total_rows" if summary else "row_count"
    counters = [k for k in event["metrics"] if "null_" in k]
    metrics = event["metrics"] | {total: 1} | dict.fromkeys(counters, 1)
    assert events.validate(event | {"metrics": metrics})
    for key in counters:
        with pytest.raises(ValueError):
            events.validate(event | {"metrics": metrics | {key: 4000}})
