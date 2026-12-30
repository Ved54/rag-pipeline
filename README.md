# PipelineIQ

A local incident assistant for [the Airflow sales pipeline](https://github.com/Ved54/airflow-daily-sales-pipeline). Two Airflow DAGs build the evidence base. One ingests task observations into PostgreSQL. The other turns versioned runbooks into searchable sections in pgvector. A read-only FastAPI service combines SQL results with retrieved text and uses a local model to select citations.

**Example question**

> Why did discovery retry and how many rows reached Bronze?

On the included recording, discovery saw four of five formats. The missing key was `s3://sales-landing/dt=2025-06-01/format=psv/orders.txt`. After one recorded retry, discovery saw all five. Five successful output events reported **140 rows**. The ingestion summary agrees. Nothing in the listing proves the supplier was late.

[Review handoff and test evidence](docs/VERIFICATION.md) · [Operator walkthrough](docs/WALKTHROUGH.md)

## Run locally

Use Docker Desktop with Compose v2, a POSIX shell and OpenSSL. The project was tested with about 8 GB of Docker memory on Apple Silicon. Expect several GB of initial downloads. The two model files total about 1 GB. No cloud credentials, remote inference, GPU or running sales project required.

```sh
./scripts/up
```

The script also applies [the reliability upgrade](sql/02-reliability.sql) to an existing database before starting the application. It generates private local credentials once in `.env`, builds the app and scheduler, checks model digests, initializes fresh PostgreSQL volumes, waits for services and runs both DAGs through Airflow. The first run can take several minutes. Keep the generated file with the volumes. Never commit it.

1. Open [Incident desk](http://localhost:8501). Select the **2025-06-01** MinIO run and click **Investigate**. Expand the timeline and inspect both discoveries and the five mapped outputs.
2. Ask “What should I check before a replay?” Expand the cited sections. Try “Did the supplier send the file late?” to see the evidence boundary.
3. Select the **2025-06-02** synthetic API run. Ask “Did HTTP 429 permanently break ingestion?” Check attempt two.
4. Select **Search all runbooks** to search without a specific run. Disable **Use local Qwen** to compare direct evidence with model-selected passages.

| Local service | Access |
| --- | --- |
| [Streamlit](http://localhost:8501) | Incident desk |
| [FastAPI](http://localhost:8100/docs) | OpenAPI, run selector, refresh history and question endpoint |
| [Airflow](http://localhost:8180) | User `admin` and `AIRFLOW_PASSWORD` from local `.env` |
| [MinIO](http://localhost:9101) | User `pipelineiq` and `S3_PASSWORD` from local `.env` |
| PostgreSQL and Ollama | Compose network only |

```sh
./scripts/refresh   # Trigger both DAGs and wait for success
./scripts/test      # With the stack running and original runbooks in place
./scripts/verify-archive  # Re-read every retained snapshot and durable reference
./scripts/stop      # Stop this project and preserve data and models
./scripts/review-test  # Disposable end-to-end review using the stopped model cache
```

## When a total is trustworthy

The API returns a reconciliation status, an optional total and the event timeline. The UI uses that same decision before displaying a metric. A successful Airflow run can contain partial ingestion audits. Check the refresh output for both.

| Status | Visible result |
| --- | --- |
| `reconciled` | Current output events match the successful summary |
| `observed` | Complete observed outputs, no current summary to cross-check |
| `disputed` | Conflicting versions of a current attempt. Withhold the total until a later attempt resolves it |
| `duplicate_destination` | More than one current task reports the same source or URI. Withhold the total |
| `summary_mismatch`, `invalid_counters`, `incomplete`, `unknown` | Suppress the total and display the discrepancy or missing evidence |

If the requested DAG or ISO date conflicts with the selection, the response asks the operator to change scope. For observed row questions, missing evidence produces an unknown result. Comparisons label contract expectations separately. The figures describe exported observations. Verifying physical Parquet objects requires an independent check in the sales stack.

## Follow the data

```mermaid
flowchart LR
    A[Sales task events] --> B[Validate and snapshot]
    F[Example traces] --> B
    B --> M[(MinIO events)]
    M --> E[Deduplicate by attempt]
    E --> P[(PostgreSQL observations)]
    D[Approved Markdown] --> C[Validate and snapshot]
    C --> S[(MinIO documents)]
    S --> V[Split changed revisions]
    V --> L[Ollama MiniLM]
    L --> K[(pgvector and full-text search)]
    U[Streamlit] --> Q[Read-only FastAPI]
    P --> Q
    K --> Q
    Q --> H[Local Qwen selects evidence IDs]
    H --> R[Validate IDs and render citations]
    R --> U
```

- [Airflow DAGs](dags/incident_pipelines.py) pass manifest keys through XCom. `sync_sales_runs` runs every 15 minutes. `index_knowledge` runs every six hours. Both also accept manual runs.
- [Event ingestion](pipelineiq/events.py) validates allowed metrics and paths, preserves retries, skips known content and quarantines conflicting identities. [SQL](sql/01-init.sql) compares sets and uses the latest outcome per mapped task. The [reconciliation views](sql/02-reliability.sql) exclude ambiguous destinations and keep earlier attempts out of current totals.
- [Knowledge ingestion](pipelineiq/knowledge.py) separates source revision, processor version and model digest. Changed sections generate new embeddings. A transaction switches the active version only after complete publication. Explicit retirement preserves history and needs no running encoder. Failed higher revisions leave a warning even after an older manifest is replayed.
- [Retrieval](pipelineiq/retrieval.py) fuses PostgreSQL full-text and exact cosine ranks, scoped to the selected DAG and active documents. SQL supplies measured facts. Qwen generates an ordered list of evidence IDs. The API validates the IDs, attaches required facts and renders the original text. This is extractive RAG. Unsupported questions can receive a limitation notice. Model outages fall back to direct evidence.
- [Test results](docs/VERIFICATION.md) cover the live containers, regression tests and a comparison with lexical retrieval. [Walkthrough](docs/WALKTHROUGH.md) includes SQL, source integration and failure exercises.

## Data sources and scope

[missing-psv.json](fixtures/missing-psv.json) is a recording from a controlled run with synthetic orders, copied from [the sales project](https://github.com/Ved54/airflow-daily-sales-pipeline/blob/4ecb407f8904afe36045773d428d5918a0f979fb/docs/missing-psv.json). [api-retry.json](fixtures/api-retry.json) is hand-authored. The [five runbooks and contracts](knowledge/) describe the reviewed sales implementation. Evaluation labels never enter the index.

The optional [importer](scripts/import-sales) copies supported operational events while the sales scheduler is running. It leaves the sales database, files and DAGs unchanged. The UI has no shell, Airflow write access or model-generated SQL.

This is a tested local portfolio implementation. It supports the MinIO and API DAGs. Other sales DAGs, final Airflow states and live warehouse financials are outside its evidence base. The demo scans small input directories and evaluates exact vectors. Larger installations need partitioned discovery, retention, authentication, monitoring and capacity tests. Use reviewed synthetic inputs only. Pattern checks cannot detect all sensitive data.
