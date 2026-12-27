"""FastAPI control plane over the ETL pipeline.

In AWS the pipeline is driven by S3 events + EventBridge; this API is the
local/operator surface for submitting batches, inspecting runs, querying
partitioned output, and replaying dead-letter records.
"""

from __future__ import annotations

from fastapi import FastAPI, HTTPException, Query

from . import __version__
from .config import Settings
from .errors import ExtractError
from .etl import Pipeline
from .schemas import IngestRequest, ReplayRequest
from .seed import SEED_RECORDS, SEED_SOURCE
from .store import Store


def create_app(pipeline: Pipeline | None = None) -> FastAPI:
    if pipeline is None:
        settings = Settings.from_env()
        pipeline = Pipeline(
            Store(settings.database_path),
            max_retries=settings.max_retries,
            retry_base_delay=settings.retry_base_delay_seconds,
        )

    app = FastAPI(
        title="AWS Serverless ETL",
        version=__version__,
        description="S3/Lambda ETL pipeline with idempotency, DLQ replay, "
        "and partitioned output. Runs locally on SQLite, deploys via SAM.",
    )
    app.state.pipeline = pipeline

    @app.get("/health")
    def health() -> dict:
        return {"status": "ok", "version": __version__, "service": "aws-serverless-etl"}

    @app.post("/api/ingest", status_code=201)
    def ingest(request: IngestRequest) -> dict:
        if request.records is None and request.content is None:
            raise HTTPException(422, "provide either 'records' or 'content'")
        try:
            if request.records is not None:
                return pipeline.run_records(request.records, source=request.source)
            assert request.content is not None
            return pipeline.run_payload(request.content, request.format, request.source)
        except ExtractError as exc:
            raise HTTPException(422, str(exc)) from exc

    @app.post("/api/seed", status_code=201)
    def seed() -> dict:
        """Load the labelled sample batch (includes duplicates + poison rows)."""
        return pipeline.run_records(SEED_RECORDS, source=SEED_SOURCE)

    @app.get("/api/runs")
    def list_runs(
        limit: int = Query(50, ge=1, le=200), offset: int = Query(0, ge=0)
    ) -> dict:
        runs = pipeline.store.list_runs(limit=limit, offset=offset)
        return {"runs": runs, "count": len(runs)}

    @app.get("/api/runs/{run_id}")
    def get_run(run_id: int) -> dict:
        run = pipeline.store.get_run(run_id)
        if run is None:
            raise HTTPException(404, f"run {run_id} not found")
        return run

    @app.get("/api/output")
    def list_output(
        status: str | None = None,
        category: str | None = None,
        partition: str | None = None,
        limit: int = Query(50, ge=1, le=200),
        offset: int = Query(0, ge=0),
    ) -> dict:
        records, total = pipeline.store.list_output(
            status=status,
            category=category,
            partition=partition,
            limit=limit,
            offset=offset,
        )
        return {"records": records, "total": total, "limit": limit, "offset": offset}

    @app.get("/api/dead-letter")
    def list_dead_letter(
        status: str | None = None,
        limit: int = Query(50, ge=1, le=200),
        offset: int = Query(0, ge=0),
    ) -> dict:
        entries = pipeline.store.list_dead_letter(
            status=status, limit=limit, offset=offset
        )
        return {"entries": entries, "count": len(entries)}

    @app.post("/api/dead-letter/{dlq_id}/replay")
    def replay_dead_letter(dlq_id: int, request: ReplayRequest | None = None) -> dict:
        try:
            result = pipeline.replay_dead_letter(
                dlq_id, request.record if request else None
            )
        except KeyError as exc:
            raise HTTPException(404, str(exc)) from exc
        if not result["replayed"] and result.get("reason") != "already replayed":
            raise HTTPException(422, {"errors": result.get("errors", [])})
        return result

    @app.get("/api/stats")
    def stats() -> dict:
        return pipeline.store.stats()

    return app


app = create_app()
