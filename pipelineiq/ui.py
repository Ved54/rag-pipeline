"""Streamlit client. All evidence is served by the read-only API."""

import requests
import streamlit as st

st.set_page_config(page_title="PipelineIQ · Incident desk", page_icon="🔎", layout="wide")
st.markdown(
    """
<style>
.stApp {background:#f6f8fb; color:#162845}
[data-testid="stSidebar"] {background:#edf2f8}
[data-testid="stMetric"],[data-testid="stVerticalBlockBorderWrapper"] {
 background:white; border-radius:12px; padding:14px 18px; border:1px solid #dde4ee}
[data-testid="stMetricValue"] {color:#075d5f;font-weight:650}
h1,h2,h3 {letter-spacing:-.035em}
.block-container {max-width:1190px;padding-top:3rem}
</style>
""",
    unsafe_allow_html=True,
)


def call(path, payload=None):
    try:
        r = requests.request(
            "POST" if payload else "GET", "http://api:8000/" + path, json=payload, timeout=150
        )
        r.raise_for_status()
        return r.json()
    except requests.RequestException:
        st.error("Cannot load evidence. Check the PipelineIQ API and try again.")
        st.stop()


with st.sidebar:
    st.title("PipelineIQ")
    st.caption("SALES OPERATIONS   /   LOCAL")
    runs = call("runs")
    labels = {f"{r['ds'] or 'Conflicting dates'} · {r['dag_id']} · {r['run_id']}": r for r in runs}
    labels["Search all runbooks"] = None
    run = labels[st.selectbox("Investigate a run", list(labels))]
    args = {}
    if run:
        args = {k: run[k] for k in ("dag_id", "run_id")}
        st.caption("RUN ID")
        st.code(run["run_id"], language=None, wrap_lines=True)
        st.caption(f"{run['events']} recorded events · UTC")
    generate = st.toggle("Use local Qwen", value=True)
    st.markdown("---")
    st.caption("KNOWLEDGE BASE")
    st.write(f"{call('health')['active_documents']} active documents")
    st.link_button("Open Airflow ↗", "http://localhost:8180")
    st.link_button("API reference ↗", "http://localhost:8100/docs")
    st.caption("Read only · No jobs can be triggered here.")

st.title("Incident desk")
st.caption("Inspect deliveries, verify recovery and find the current runbook.")
is_api = run and run["dag_id"] == "ingest_api_orders"
examples = (
    [
        "Did HTTP 429 permanently break ingestion?",
        "How many API rows landed?",
        "What should I check before a replay?",
    ]
    if is_api
    else [
        "Why did discovery retry and how many rows reached Bronze?",
        "Did the supplier send the file late?",
        "What should I check before a replay?",
    ]
)
if not run:
    examples = [
        "What is the delivery contract?",
        "How does API pagination work?",
        "What should I check before a replay?",
    ]
scope = (str(args), generate)
if st.session_state.get("scope") != scope:
    st.session_state.update(scope=scope, question=examples[0], result=None)
buttons = st.columns(3)
for button, example in zip(buttons, examples, strict=False):
    if button.button(example, width="stretch"):
        st.session_state.question = example
with st.form("question_form"):
    left, right = st.columns([5, 1], vertical_alignment="bottom")
    question = left.text_input("Ask about the evidence", key="question", max_chars=500)
    submitted = right.form_submit_button("Investigate", type="primary", width="stretch")
if submitted and len(question.strip()) >= 2:
    with st.spinner("Reading events and matching runbooks…"):
        st.session_state.result = (
            question,
            call("ask", dict(args, question=question, generate=generate)),
        )
if st.session_state.result:
    asked, result = st.session_state.result
    report = result["report"]
    if report:
        status = report["reconciliation"]
        if report["contested_retry"]:
            st.warning("Retry cause contested. Inspect the competing reports in the timeline.")
        if report["warning"]:
            st.warning(report["warning"])
    if report and not result.get("metric"):
        a, b, c = st.columns(3)
        a.metric("Recorded retries", report["retry_events"] if report["ds"] else "Unknown")
        b.metric(
            "Distinct destinations",
            status["destinations"] if status["destinations"] is not None else "Disputed",
        )
        c.metric(
            "Bronze rows observed", status["total"] if status["total"] is not None else "Unknown"
        )
        st.caption(
            f"{report['dag_id']} · {report['ds'] or 'Conflicting dates'} · {status['status'].replace('_', ' ')}"
        )
    with st.container(border=True):
        st.subheader(asked)
        if result["notice"] and (not report or result["notice"] != report["warning"]):
            st.info(result["notice"])
        for item in result["answer"]:
            st.write(f"`{item['id']}`  **{item['kind']}**  {item['text']}")
        st.caption(f"{result['method']} · {result['retrieval']} retrieval")
    if any(p["stale"] for p in result["sources"]):
        st.warning(
            "A newer revision is pending or a refresh failed. Check the last published revision before acting."
        )
    for i, p in enumerate(result["sources"], 1):
        with st.expander(f"K{i}   ·   {p['citation']}"):
            st.text(p["body"])
            st.code(p["object_key"], language=None, wrap_lines=True)
    if report:
        st.subheader("Event timeline")
        for e in report["timeline"]:
            with st.expander(
                f"{e['event_time'][11:19]}   ·   {e['task_id']}   ·   attempt {e['attempt']}   ·   {e['state']}"
            ):
                st.json(e)
        st.caption("Task observations only. Confirm the final DAG state in Airflow.")
else:
    st.info("Choose a question above or type your own, then select Investigate.")
with st.expander("Pipeline refresh history"):
    st.json(call("refreshes"))
