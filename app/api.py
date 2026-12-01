"""FastAPI application: span ingestion, trace lookup, and status."""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import List, Optional

from fastapi import FastAPI, HTTPException, Query, Request, Response, status
from pydantic import BaseModel, Field

from .attribution import Attributor
from .config import Settings
from .models import SpanIn
from .sampler import TailSampler
from .storage import ArchiveStore


class BatchIn(BaseModel):
    spans: List[SpanIn] = Field(..., min_length=1, max_length=10_000)


class BatchOut(BaseModel):
    accepted: int
    duplicate: int
    expired: int
    evicted: int
    write_failed: int
    results: List[dict]


class AttributionGroup(BaseModel):
    service: str
    operation: str
    trace_count: int
    sample_trace_id: str


class AttributionResponse(BaseModel):
    start_ms: int
    end_ms: int
    generated_at_ms: Optional[int]
    trace_count: int
    group_count: int
    groups: List[AttributionGroup]


def _http_status(result: dict) -> int:
    if result.get("write_failed"):
        # The caller may re-report the segment within its window.
        return status.HTTP_503_SERVICE_UNAVAILABLE
    if result.get("expired") or result.get("evicted"):
        return status.HTTP_200_OK
    return status.HTTP_200_OK


def create_app(
    settings: Optional[Settings] = None,
    store: Optional[ArchiveStore] = None,
    sampler: Optional[TailSampler] = None,
    *,
    start_sweeper: bool = True,
) -> FastAPI:
    settings = settings or Settings.from_env()
    store = store or ArchiveStore(settings.db_path)
    sampler = sampler or TailSampler(store, settings)

    # Reuse per-trace attributions across window queries until the trace
    # gains new archived segments.
    attributor = getattr(sampler, "attributor", None)
    if attributor is None:
        attributor = Attributor(store)
        sampler.add_archive_listener(attributor)
        sampler.attributor = attributor

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if start_sweeper:
            sampler.start()
        try:
            yield
        finally:
            if start_sweeper:
                sampler.stop()
            store.close()

    app = FastAPI(
        title="trace-tail-sampler",
        version="1.0.0",
        description=(
            "Single-process tail sampling for gateway 5xx traces. "
            "Gateway and downstream spans may be reported in any order."
        ),
        lifespan=lifespan,
    )
    app.state.settings = settings
    app.state.store = store
    app.state.sampler = sampler
    app.state.attributor = attributor

    @app.get("/healthz")
    def healthz() -> dict:
        return {"status": "ok"}

    @app.get("/stats")
    def stats() -> dict:
        body = sampler.stats()
        body["attribution_cache"] = attributor.cache_stats()
        return body

    @app.post("/spans", status_code=status.HTTP_200_OK)
    def ingest_span(span: SpanIn, response: Response) -> dict:
        result = sampler.ingest(span)
        response.status_code = _http_status(result)
        return result

    @app.post("/spans/batch", response_model=BatchOut)
    def ingest_batch(batch: BatchIn) -> BatchOut:
        results = [sampler.ingest(span) for span in batch.spans]
        return BatchOut(
            accepted=sum(1 for r in results if r["status"] == "accepted"),
            duplicate=sum(1 for r in results if r["status"] == "duplicate"),
            expired=sum(1 for r in results if r["status"] == "expired"),
            evicted=sum(1 for r in results if r["status"] == "evicted"),
            write_failed=sum(
                1 for r in results if r["status"] == "write_failed"
            ),
            results=results,
        )

    @app.get("/traces/{trace_id}")
    def get_trace(trace_id: str, request: Request) -> dict:
        trace = store.get_trace(trace_id)
        if trace is None:
            # Distinguish "still being collected" from "never seen".
            staged = sampler.staged_summary(trace_id)
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail={
                    "message": "trace not archived",
                    "trace_id": trace_id,
                    "staged": staged,
                },
            )
        return trace

    @app.get("/traces")
    def recent_traces(limit: int = Query(default=50, ge=1, le=500)) -> dict:
        return {"traces": store.recent_traces(limit)}

    @app.get(
        "/attributions",
        response_model=AttributionResponse,
        summary="Attribute gateway 5xx traces in a time window",
    )
    def attribute_window(
        start_ms: int = Query(
            ...,
            ge=0,
            description="Window start, epoch ms; gateway root spans starting "
            "at this instant are included.",
        ),
        end_ms: int = Query(
            ...,
            ge=0,
            description="Window end, epoch ms (inclusive).",
        ),
    ) -> AttributionResponse:
        if end_ms < start_ms:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail={
                    "message": "end_ms must be greater than or equal to start_ms",
                    "start_ms": start_ms,
                    "end_ms": end_ms,
                },
            )
        result = attributor.attribute_window(start_ms, end_ms)
        return AttributionResponse(**result)

    return app
