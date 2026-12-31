"""Destructive probes only for the disposable stack created by scripts/review-test."""

import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import psycopg2
import pytest
import requests
from streamlit.testing.v1 import AppTest

from pipelineiq import events, integrity, knowledge, storage
from pipelineiq.retrieval import rows

FILES = json.loads(Path("fixtures/missing-psv.json").read_text())
API = json.loads(Path("fixtures/api-retry.json").read_text())
URL = "http://api:8000"


def expect(condition, message):
    if not condition:
        raise AssertionError(message)


def make(run, items):
    return [e | {"run_id": run} for e in items]


def count(event, n):
    return event | {"metrics": event["metrics"] | {"row_count": n}}


def seed():
    payload = list(scoped_inputs())
    for i in range(6):
        pair = [API[1], count(API[1], 620)]
        payload += make(f"d{i}", pair if i % 2 else pair[::-1])
    payload += make("duplicate", FILES + [FILES[3] | {"map_index": 5}])
    payload += make("nosummary", FILES[:-1] + [count(FILES[3], 43) | {"map_index": 5}])
    payload += make("first", FILES[:1]) + make("only429", API[:1])
    payload += make(
        "mismatch",
        FILES[:-1] + [FILES[-1] | {"metrics": FILES[-1]["metrics"] | {"total_rows": 151}}],
    )
    payload += make(
        "later_failure", FILES + [FILES[3] | {"attempt": 2, "state": "failed", "metrics": {}}]
    )
    print(json.dumps(payload))


def ask(dag, run, q, generate):
    response = requests.post(
        URL + "/ask",
        json={"question": q, "dag_id": dag, "run_id": run, "generate": generate},
        timeout=120,
    )
    response.raise_for_status()
    return response.json()


def alternate_date():
    event = count(API[1], 620)
    event["metrics"]["output_uri"] = event["metrics"]["output_uri"].replace("06-02", "06-03")
    return event | {"attempt": 3, "ds": "2025-06-03"}


def scoped_inputs():
    for i in range(6):
        pair = [API[1], alternate_date()]
        yield from make(f"dates{i}", pair if i % 2 else pair[::-1])
    for i in range(2):
        retries = [API[0], API[0] | {"metrics": {"http_status": 503}}]
        yield from make(f"retry{i}", (retries if i else retries[::-1]) + [API[1]])
    csv = count(FILES[3], 37)
    csv["metrics"]["null_timestamps"] = 0
    summary = FILES[-1] | {
        "metrics": FILES[-1]["metrics"] | {"total_rows": 142, "total_null_timestamps": 4}
    }
    yield from make(
        "unequal", FILES[:4] + [count(FILES[4], 21)] + FILES[5:-1] + [csv | {"attempt": 2}, summary]
    )
    yield from make("twice", [API[0], API[0] | {"attempt": 2}, API[1] | {"attempt": 3}])
    yield from make("no_csv", FILES[:3] + FILES[4:-1])


def investigate(run, question, generate):
    app = AppTest.from_file("../pipelineiq/ui.py", default_timeout=120).run()
    option = next(v for v in app.selectbox[0].options if v.endswith(" · " + run))
    app.selectbox[0].select(option).run()
    app.toggle[0].set_value(generate).run()
    if question:
        app.text_input[0].set_value(question)
    app.button[-1].click().run()
    assert not app.exception and not app.error
    return app


def check_partition(db, run):
    assert rows(db, "SELECT ds,status,total FROM ops.reconciliation WHERE run_id=%s", (run,)) == [
        {"ds": None, "status": "partition_conflict", "total": None}
    ]
    for generate in (True, False):
        result = ask(events.API, run, "How many API rows landed?", generate)
        report = result["report"]
        assert result["notice"] and not result["answer"] and report["ds"] is None
        assert report["reconciliation"]["dates"] == ["2025-06-02", "2025-06-03"]
        assert report["reconciliation"]["total"] is None and not report["outputs"]
        assert not report["evidence"] and report["retry_events"] is None
    check_ui(run, True)


def check_scoped(db, s3):
    for i in range(6):
        check_partition(db, f"dates{i}")
    for i in range(3):
        run = f"dates_split{i}"
        pair = make(run, [API[1], alternate_date()])
        keys = [manifest(s3, [e]) for e in pair]
        if i == 2:
            with ThreadPoolExecutor(2) as pool:
                list(pool.map(events.sync, keys))
        else:
            for key in keys if i else keys[::-1]:
                events.sync(key)
        check_partition(db, run)
        events.sync(manifest(s3, make(run, [API[1] | {"attempt": 4}])))
        assert events.sync(manifest(s3, pair)) == {"unchanged": 2}
        check_partition(db, run)
    # Prior versions left different-attempt date mismatches only in the
    # reject log and MinIO. Simulate an upgrade with no local copy left.
    event, alternate = make("legacy_dates", [API[1], alternate_date()])
    original = manifest(s3, [event])
    events.sync(original)
    key = storage.put(s3, "events", alternate)
    with storage.audit("events.sync") as (cur, batch, stats):
        storage.reject(cur, batch, key, "partition_mismatch")
        stats["rejected"] += 1
    assert events.sync(original) == {"unchanged": 1, "rejected": 1}
    check_partition(db, "legacy_dates")
    assert events.sync(original) == {"unchanged": 1}
    print(
        "Six conflicting dates, split arrivals, race, legacy rejection, replay and later attempts withheld."
    )
    for generate in (True, False):
        for i in range(2):
            q = "Which HTTP code caused the retry?"
            run = f"retry{i}"
            result = ask(events.API, run, q, generate)
            report = result["report"]
            assert report["retry_events"] == 1 and report["reconciliation"]["total"] == 62
            assert (
                report["timeline"][0]["disputed"]
                and len(report["timeline"][0]["alternatives"]) == 1
            )
            assert result["notice"] and result["required_ids"] == ["R"]
            (item,) = result["answer"]
            assert (
                "contested" in item["text"]
                and "429" not in item["text"]
                and "503" not in item["text"]
            )
            retry = report["timeline"][0]
            refs = [retry["object_key"], *retry["alternatives"]]
            assert {storage.get(s3, ref)["metrics"]["http_status"] for ref in refs} == {429, 503}
            app = investigate(run, q, generate)
            visible = " ".join(m.value for m in app.markdown)
            assert app.warning and "contested" in visible
            assert "429" not in visible and "503" not in visible
        for run, q, key, value in [
            (
                "unequal",
                "How many records were in the CSV file?",
                "F_CSV",
                "37 Bronze rows on attempt 2",
            ),
            ("unequal", "How many rows did PSV contribute?", "F_PSV", "21 Bronze rows"),
            (
                "unequal",
                "How many CSV rows had null timestamps?",
                "N_TIMESTAMPS_CSV",
                "0 rows with null timestamps",
            ),
            (
                "unequal",
                "How many rows had null timestamps?",
                "N_TIMESTAMPS",
                "4 rows with null timestamps",
            ),
            ("unequal", "How many rows reached Bronze?", "B", "142 Bronze rows"),
            ("twice", "What was the retry count?", "R", "Recorded retry events: 2."),
            ("twice", "How many retries were recorded?", "R", "Recorded retry events: 2."),
        ]:
            dag = events.API if run == "twice" else events.FILES
            result = ask(dag, run, q, generate)
            assert result["method"] == (knowledge.models.CHAT if generate else "extractive")
            assert result["required_ids"] == result["selected_ids"] == [key]
            (item,) = result["answer"]
            assert item["kind"] == "Observed" and item["id"] == key and value in item["text"]
            app = investigate(run, q, generate)
            assert any(value in m.value for m in app.markdown)
            if key != "B":
                assert not app.metric
        result = ask(events.FILES, "no_csv", "How many rows were in the CSV file?", generate)
        assert result["notice"] and not result["answer"]
    print(
        "Disputed retry, uneven files, zero nulls, missing source, retries and total checked in HTTP/UI."
    )


def mixed_guides(db, s3):
    def state():
        return rows(
            db,
            """SELECT v.doc,v.revision,r.revision AS requested,v.stale,r.pending,r.failure
          FROM knowledge.versions v JOIN knowledge.requests r USING(doc)
          WHERE v.active AND v.doc IN ('api','replay') ORDER BY v.doc""",
        )

    for rev, names in [(3, ("api", "replay")), (4, ("replay", "api"))]:
        keys = []
        for name in names:
            doc = knowledge.parse(name, Path(f"knowledge/{name}.md").read_text())
            doc.update(revision=rev, body=doc["body"] + f" Verify approval step {rev}.")
            keys.append(storage.put(s3, "documents", doc))
        batch = storage.put(s3, "knowledge-manifests", keys)
        with patch.object(knowledge.models, "embed", return_value=[]), pytest.raises(ValueError):
            knowledge.index(batch)
        failed = state()
        assert len(failed) == 2
        assert all(
            r["stale"] and r["pending"] and r["requested"] == rev > r["revision"] for r in failed
        )
        assert [r["doc"] for r in failed if r["failure"]] == [names[0]]
        for name, q in [
            ("api", "How does API pagination work?"),
            ("replay", "What should I check before replay?"),
        ]:
            result = ask(None, None, q, False)
            assert any(p["doc"] == name and p["stale"] for p in result["sources"])
        assert knowledge.index(batch)["published"] == 2
        assert all(
            r["revision"] == rev and not (r["pending"] or r["stale"] or r["failure"])
            for r in state()
        )
    print(
        "Both guide orders showed two pending replacements after first encoder failure and cleared on recovery."
    )


def check_ui(run, generate):
    app = investigate(run, None, generate)
    assert app.warning
    assert app.metric[-1].value == "Unknown"


def checks(db):
    for i in range(6):
        result = ask(events.API, f"d{i}", "How many API rows landed?", i % 2 == 0)
        assert result["notice"] and not result["answer"]
        report = result["report"]
        assert report["reconciliation"]["status"] == "disputed" and not report["outputs"]
        assert len(report["timeline"][0]["alternatives"]) == 1
    for run, state in [
        ("duplicate", "duplicate_destination"),
        ("nosummary", "duplicate_destination"),
        ("first", "unknown"),
        ("only429", "unknown"),
        ("mismatch", "summary_mismatch"),
        ("later_failure", "summary_mismatch"),
    ]:
        dag = events.API if run == "only429" else events.FILES
        for generate in (False, True):
            a = ask(dag, run, "How many rows were observed?", generate)
            assert a["answer_type"] == "unknown" and not a["answer"] and a["notice"]
            assert a["report"]["reconciliation"]["status"] == state
            assert a["report"]["reconciliation"]["total"] is None
            if run in ("duplicate", "mismatch", "nosummary"):
                check_ui(run, generate)
    for generate in (False, True):
        for q in ("How many API rows landed?", "How many rows on 2025-09-17?"):
            r = ask(events.FILES, FILES[0]["run_id"], q, generate)
            assert r["answer_type"] == "scope_mismatch" and not r["report"]
        r = ask(
            events.FILES,
            FILES[0]["run_id"],
            "How many rows should I see versus how many actually landed?",
            generate,
        )
        assert [a["kind"] for a in r["answer"]] == ["Observed", "Expected"]
    assert not rows(
        db, "SELECT * FROM ops.run_outputs WHERE run_id IN ('duplicate','nosummary','d0')"
    )
    print("SQL, HTTP, UI and scope checks passed")


def manifest(s3, items):
    return storage.put(s3, "event-manifests", [storage.put(s3, "events", e) for e in items])


def conflicts(db, s3):
    def state(run):
        return rows(db, "SELECT status,total FROM ops.reconciliation WHERE run_id=%s", (run,))[0]

    for i in (0, 1):
        run = f"split{i}"
        pair = make(run, [API[1], count(API[1], 620)])
        a, b = [manifest(s3, [e]) for e in (pair if i else pair[::-1])]
        events.sync(a)
        events.sync(b)
        assert state(run)["status"] == "disputed"
        assert events.sync(a) == events.sync(b) == {"unchanged": 1}
        events.sync(manifest(s3, make(run, [API[1] | {"attempt": 3}])))
        events.sync(a)
        assert state(run)["total"] == 62
    keys = [manifest(s3, [e]) for e in make("race", [API[1], count(API[1], 620)])]
    with ThreadPoolExecutor(2) as pool:
        list(pool.map(events.sync, keys))
    assert state("race") == {"status": "disputed", "total": None}
    events.sync(manifest(s3, make("late", [count(FILES[3], 333)])))
    events.sync(manifest(s3, make("late", FILES)))
    assert state("late")["status"] == "disputed"
    print("Concurrent and split batches, replay and later correction passed")


def archive(db, s3):
    event = make("corrupt", [API[1]])[0]
    key = manifest(s3, [event])
    events.sync(key)
    obj = storage.get(s3, key)[0]
    try:
        s3.put_object(Bucket=storage.BUCKET, Key=obj, Body=b"wrong")
        assert events.sync(key) == {"unchanged": 1}
        assert integrity.verify(db, s3)[1] == {obj: "ValueError"}
        assert rows(db, "SELECT rows FROM ops.run_outputs WHERE run_id='corrupt'") == [{"rows": 62}]
    finally:
        s3.put_object(Bucket=storage.BUCKET, Key=obj, Body=storage.encode(event))
    assert not integrity.verify(db, s3)[1]
    print("Retained corrupt snapshot identified. SQL unchanged. Archive restored.")


def guide(s3, rev):
    doc = knowledge.parse("replay", Path("knowledge/replay.md").read_text())
    doc["revision"] = rev
    if rev == 2:
        doc["body"] = doc["body"].replace("1. Check", "1. Verify approvals. Check")
    if rev == 5:
        doc.update(body="", retired=True)
    return storage.put(s3, "knowledge-manifests", [storage.put(s3, "documents", doc)])


def recovery(db, s3):
    v2 = guide(s3, 2)

    def current():
        return rows(
            db, "SELECT revision,stale FROM knowledge.versions WHERE doc='replay' AND active"
        )

    with patch.object(knowledge.models, "embed", return_value=[]):
        try:
            knowledge.index(v2)
        except ValueError:
            pass
        else:
            raise AssertionError("Partial embedding published")
    assert knowledge.index(guide(s3, 1))["rejected"] == 1
    assert current() == [{"revision": 1, "stale": True}]
    assert any(
        p["stale"] for p in ask(None, None, "What should I check before replay?", False)["sources"]
    )
    assert knowledge.index(v2) == {"embedded": 1, "published": 1, "reused": 1}
    assert current() == [{"revision": 2, "stale": False}]
    print("Old replay preserved warning. Recovery published one embedding and reused one.")


def offline(db, s3):
    check_ui("duplicate", True)
    check_ui("mismatch", True)
    assert knowledge.index(guide(s3, 5)) == {"embedded": 0, "retired": 1, "reused": 0}
    assert knowledge.index(guide(s3, 2))["rejected"] == 1
    no_guide()
    print("Offline warnings and model-independent withdrawal passed")


def no_guide():
    r = ask(None, None, "What should I check before a replay?", True)
    assert not r["answer"] and "No current" in r["notice"]
    assert not any(p["doc"] == "replay" for p in r["sources"])


if __name__ == "__main__":
    expect(os.getenv("IQ_DISPOSABLE") == "1", "Use scripts/review-test in a disposable project")
    with closing(psycopg2.connect("")) as conn:
        conn.autocommit = True
        s3 = storage.client()
        if sys.argv[1] == "mutation":
            before = rows(
                conn, "SELECT count(*) AS n FROM audit.rejects WHERE reason='invalid_event_file'"
            )[0]["n"]
            # Simulate a missing durable rejection write. Only an assertion
            # failure in the target test should count as a killed mutation.
            from test_ingestion import test_invalid_snapshot_quarantine

            with (
                TemporaryDirectory() as tmp,
                pytest.MonkeyPatch.context() as mp,
                patch.object(events, "reject", return_value=None),
                pytest.raises(AssertionError, match="batch rejection missing"),
            ):
                test_invalid_snapshot_quarantine(Path(tmp), mp, conn)
            print("Missing reject write detected with", before, "historical rejects")
        elif sys.argv[1] == "seed":
            seed()
        elif sys.argv[1] == "check":
            checks(conn)
            check_scoped(conn, s3)
            conflicts(conn, s3)
            archive(conn, s3)
            recovery(conn, s3)
            mixed_guides(conn, s3)
        elif sys.argv[1] == "offline":
            offline(conn, s3)
        elif sys.argv[1] == "online":
            no_guide()
            print("Restored hybrid retrieval continues to exclude the withdrawn guide.")
