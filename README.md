# PipelineIQ

A local incident assistant for [the Airflow sales pipeline](https://github.com/Ved54/airflow-daily-sales-pipeline). Two Airflow DAGs build the evidence base. One ingests task observations into PostgreSQL. The other turns versioned runbooks into searchable sections in pgvector. A read-only FastAPI service combines SQL results with retrieved text and uses a local model to select citations.

**Example question**

> Why did discovery retry and how many rows reached Bronze?

On the included recording, discovery saw four of five formats. The missing key was `s3://sales-landing/dt=2025-06-01/format=psv/orders.txt`. After one recorded retry, discovery saw all five. Five successful outputs contained **140 rows**. The ingestion summary agrees. Nothing in the listing proves the supplier was late.

## Run locally

Use Docker Desktop with Compose v2, a POSIX shell and OpenSSL. The project was tested with about 8 GB of Docker memory on Apple Silicon. Expect several GB of initial downloads. The two model files total about 1 GB. No cloud credentials, remote inference, GPU or running sales project required.

```sh
./scripts/up
```

This generates private local credentials once in `.env`, builds the app and scheduler, checks model digests, initializes fresh PostgreSQL volumes, waits for services and runs both DAGs through Airflow. The first run can take several minutes. Keep the generated file with the volumes. Never commit it.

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
./scripts/stop      # Stop this project and preserve data and models
```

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
- [Event ingestion](pipelineiq/events.py) validates allowed metrics and paths, preserves retries, skips known content and quarantines conflicting identities. [SQL](sql/01-init.sql) compares sets and uses the latest outcome per mapped task. Replaying a run never adds its old output to the new one.
- [Knowledge ingestion](pipelineiq/knowledge.py) separates source revision, processor version and model digest. Changed sections generate new embeddings. A transaction switches the active version only after complete publication. Explicit retirement preserves history.
- [Retrieval](pipelineiq/retrieval.py) fuses PostgreSQL full-text and exact cosine ranks, scoped to the selected DAG and active documents. SQL supplies measured facts. Qwen generates an ordered list of evidence IDs. The API validates the IDs, attaches required facts and renders the original text. This is extractive RAG. Unsupported questions can receive a limitation notice. Model outages fall back to direct evidence.
- [Test results](docs/VERIFICATION.md) cover the live containers, regression tests and a comparison with lexical retrieval. [Walkthrough](docs/WALKTHROUGH.md) includes SQL, source integration and failure exercises.

## Data sources and scope

[missing-psv.json](fixtures/missing-psv.json) is a recording from a controlled run with synthetic orders, copied from [the sales project](https://github.com/Ved54/airflow-daily-sales-pipeline/blob/4ecb407f8904afe36045773d428d5918a0f979fb/docs/missing-psv.json). [api-retry.json](fixtures/api-retry.json) is hand-authored. The [five runbooks and contracts](knowledge/) describe the reviewed sales implementation. Evaluation labels never enter the index.

The optional [importer](scripts/import-sales) copies supported operational events while the sales scheduler is running. It leaves the sales database, files and DAGs unchanged. The UI has no shell, Airflow write access or model-generated SQL.

This is a tested local portfolio implementation. It supports the MinIO and API DAGs. Other sales DAGs, final Airflow states and live warehouse financials are outside its evidence base. The demo scans small input directories and evaluates exact vectors. Larger installations need partitioned discovery, retention, authentication, monitoring and capacity tests. Use reviewed synthetic inputs only. Pattern checks cannot detect all sensitive data.
