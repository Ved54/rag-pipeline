from contextlib import closing
from typing import Annotated, Literal

import psycopg2
from fastapi import Depends, FastAPI, HTTPException
from pydantic import BaseModel, ConfigDict, Field

from pipelineiq.retrieval import answer, rows, runs

app = FastAPI(title="PipelineIQ", version="1.0")


def connection():
    with closing(psycopg2.connect("", connect_timeout=5)) as db:
        db.set_session(readonly=True, isolation_level="REPEATABLE READ")
        yield db


ReadSession = Annotated[object, Depends(connection)]


class Question(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    question: str = Field(min_length=2, max_length=500)
    dag_id: Literal["ingest_minio_files", "ingest_api_orders"] | None = None
    run_id: str | None = Field(default=None, min_length=1, max_length=250)
    generate: bool = True


@app.get("/health")
def health(db: ReadSession):
    return rows(
        db,
        "SELECT count(*) AS active_documents FROM knowledge.versions WHERE active AND NOT retired",
    )[0]


@app.get("/runs")
def list_runs(db: ReadSession):
    return runs(db)


@app.get("/refreshes")
def refreshes(db: ReadSession):
    return rows(db, "SELECT * FROM audit.ingestions ORDER BY id DESC LIMIT 15")


@app.post("/ask")
def ask(request: Question, db: ReadSession):
    if request.run_id and not request.dag_id:
        raise HTTPException(422, "Provide a DAG for the selected run")
    try:
        return answer(db, request.question, request.dag_id, request.run_id, request.generate)
    except LookupError as exc:
        raise HTTPException(404, "Unknown run") from exc
