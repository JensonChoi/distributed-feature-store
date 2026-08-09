from __future__ import annotations

import re
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

import redis
import uvicorn
from fastapi import Body, Depends, FastAPI, HTTPException, Query, Request, Response
from fastapi.encoders import jsonable_encoder
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from sqlalchemy import text
from sqlalchemy.orm import Session

from feature_store.artifacts import ArtifactStorage
from feature_store.config import get_settings
from feature_store.db import SessionLocal, init_db
from feature_store.discovery import DiscoveryService
from feature_store.jobs import JobService, serialize_attempt, serialize_job, serialize_partition
from feature_store.models import (
    ApplyResult,
    DiscoveryResponse,
    HistoricalQuery,
    IncrementalMaterializationRequest,
    JobAttemptPage,
    JobCancellationRequest,
    JobKind,
    JobPage,
    JobPartitionPage,
    JobRequest,
    JobResponse,
    JobStatus,
    OnlineQuery,
    QueryResponse,
    RegistryActivationRequest,
    RegistryDeprecationRequest,
    RegistryDescriptor,
    RegistryManifest,
    RegistryMetadataUpdate,
    RegistryObjectKind,
    RegistryPlan,
    RegistryTarget,
    ScheduleCreate,
    SchedulePatch,
    ScheduleResponse,
)
from feature_store.observability import METRICS, configure_logging
from feature_store.offline import OfflineStore
from feature_store.online import OnlineStore
from feature_store.pit import HistoricalRetriever
from feature_store.registry import Registry, RegistryConflictError, RegistryNotFoundError
from feature_store.schedules import ScheduleService, serialize_schedule


def get_session() -> Any:
    with SessionLocal() as session:
        yield session


def get_artifact_storage() -> ArtifactStorage:
    return ArtifactStorage()


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    configure_logging(get_settings().log_level)
    init_db()
    yield


app = FastAPI(
    title="Distributed Feature Store",
    version="0.1.0",
    description="Versioned offline and online features with point-in-time retrieval.",
    lifespan=lifespan,
)

UI_DIRECTORY = Path(__file__).with_name("ui")
app.mount("/ui/assets", StaticFiles(directory=UI_DIRECTORY), name="discovery-ui-assets")


@app.middleware("http")
async def observe_requests(request: Request, call_next: Any) -> Response:
    started = time.perf_counter()
    request_id = request.headers.get("x-request-id", str(uuid.uuid4()))
    response = await call_next(request)
    route = request.scope.get("route")
    path = getattr(route, "path", request.url.path)
    METRICS.http_requests.labels(request.method, path, response.status_code).inc()
    METRICS.http_duration.labels(path).observe(time.perf_counter() - started)
    response.headers["x-request-id"] = request_id
    return cast(Response, response)


@app.exception_handler(RegistryNotFoundError)
async def not_found(_: Request, exc: RegistryNotFoundError) -> JSONResponse:
    return JSONResponse(status_code=404, content={"detail": str(exc).strip("'")})


@app.exception_handler(RegistryConflictError)
async def conflict(_: Request, exc: RegistryConflictError) -> JSONResponse:
    return JSONResponse(status_code=409, content={"detail": str(exc)})


@app.exception_handler(ValueError)
async def invalid_request(_: Request, exc: ValueError) -> JSONResponse:
    return JSONResponse(status_code=422, content={"detail": str(exc)})


@app.get("/health/live")
def live() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/health/ready")
def ready(session: Session = Depends(get_session)) -> dict[str, str]:
    try:
        session.execute(text("SELECT 1"))
        redis.Redis.from_url(get_settings().redis_url).ping()
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"dependency unavailable: {exc}") from exc
    return {"status": "ready"}


@app.get("/metrics", include_in_schema=False)
def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/ui", include_in_schema=False)
@app.get("/ui/", include_in_schema=False)
def discovery_ui() -> FileResponse:
    return FileResponse(UI_DIRECTORY / "index.html", media_type="text/html")


@app.get("/v1/discovery", response_model=DiscoveryResponse)
def discovery(session: Session = Depends(get_session)) -> DiscoveryResponse:
    return DiscoveryService(session).snapshot()


@app.post("/v1/registry/apply", response_model=ApplyResult)
def apply_registry(
    manifest: RegistryManifest, session: Session = Depends(get_session)
) -> ApplyResult:
    return Registry(session).apply(manifest)


@app.post("/v1/registry/validate", response_model=RegistryPlan)
def validate_registry(
    manifest: RegistryManifest, session: Session = Depends(get_session)
) -> RegistryPlan:
    return Registry(session).validate(manifest)


@app.post("/v1/registry/plan", response_model=RegistryPlan)
def plan_registry(
    manifest: RegistryManifest, session: Session = Depends(get_session)
) -> RegistryPlan:
    return Registry(session).plan(manifest)


@app.get("/v1/registry")
def list_registry(
    kind: str | None = None, session: Session = Depends(get_session)
) -> list[dict[str, Any]]:
    return Registry(session).list_records(kind)


@app.get("/v1/registry/object", response_model=RegistryDescriptor)
def describe_registry_object(
    kind: RegistryObjectKind,
    name: str,
    version: str | None = None,
    feature: str | None = None,
    session: Session = Depends(get_session),
) -> RegistryDescriptor:
    return Registry(session).describe(
        RegistryTarget(kind=kind, name=name, version=version, feature=feature)
    )


@app.patch("/v1/registry/object/metadata", response_model=RegistryDescriptor)
def patch_registry_metadata(
    update: RegistryMetadataUpdate, session: Session = Depends(get_session)
) -> RegistryDescriptor:
    return Registry(session).patch_metadata(update.target, update.patch)


@app.post("/v1/registry/object:deprecate", response_model=RegistryDescriptor)
def deprecate_registry_object(
    request: RegistryDeprecationRequest, session: Session = Depends(get_session)
) -> RegistryDescriptor:
    return Registry(session).deprecate(
        request.target, message=request.message, replacement=request.replacement
    )


@app.post("/v1/registry/object:activate", response_model=RegistryDescriptor)
def activate_registry_object(
    request: RegistryActivationRequest, session: Session = Depends(get_session)
) -> RegistryDescriptor:
    return Registry(session).reactivate(request.target)


@app.post("/v1/online-features:read", response_model=QueryResponse)
def online_read(query: OnlineQuery, session: Session = Depends(get_session)) -> QueryResponse:
    return OnlineStore().read(
        Registry(session), query.entities, query.features, query.feature_service
    )


@app.post("/v1/historical-features:query", response_model=QueryResponse | JobResponse)
def historical_query(
    query: HistoricalQuery,
    session: Session = Depends(get_session),
    artifacts: ArtifactStorage = Depends(get_artifact_storage),
) -> QueryResponse | JSONResponse:
    retriever = HistoricalRetriever(Registry(session), OfflineStore())
    if len(query.observations) > get_settings().inline_query_limit:
        resolved = retriever.validate(query.observations, query.features, query.feature_service)
        warnings = retriever.registry.warnings_for_query(query.features, query.feature_service)
        job = JobService(session).create_historical_query(
            query, resolved, artifacts, warnings=warnings
        )
        return JSONResponse(
            status_code=202,
            content=jsonable_encoder(JobResponse.model_validate(serialize_job(job))),
        )
    return retriever.query(query.observations, query.features, query.feature_service)


@app.post("/v1/jobs/backfills", status_code=202, response_model=JobResponse)
def create_backfill(request: JobRequest, session: Session = Depends(get_session)) -> dict[str, Any]:
    Registry(session).feature_view(request.feature_view)
    return serialize_job(JobService(session).create(JobKind.BACKFILL, request))


@app.post("/v1/jobs/materializations", status_code=202, response_model=JobResponse)
def create_materialization(
    request: JobRequest, session: Session = Depends(get_session)
) -> dict[str, Any]:
    Registry(session).feature_view(request.feature_view)
    return serialize_job(JobService(session).create(JobKind.MATERIALIZE, request))


@app.post("/v1/jobs/materializations:incremental", status_code=202, response_model=JobResponse)
def create_incremental_materialization(
    request: IncrementalMaterializationRequest,
    session: Session = Depends(get_session),
) -> dict[str, Any]:
    view = Registry(session).feature_view(request.feature_view)
    if request.feature_view != view.ref:
        raise ValueError("feature_view must pin an exact version")
    return serialize_job(JobService(session).create_incremental_materialization(request))


@app.get("/v1/jobs", response_model=JobPage)
def list_jobs(
    status: list[JobStatus] | None = Query(default=None),
    kind: list[JobKind] | None = Query(default=None),
    feature_view: str | None = None,
    created_after: datetime | None = None,
    created_before: datetime | None = None,
    cursor: str | None = None,
    limit: int = Query(default=50, ge=1, le=200),
    session: Session = Depends(get_session),
) -> dict[str, Any]:
    if feature_view is not None and not re.fullmatch(
        r"[a-z][a-z0-9_]{1,62}@(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)",
        feature_view,
    ):
        raise HTTPException(status_code=422, detail="feature_view must pin an exact version")
    for name, value in (("created_after", created_after), ("created_before", created_before)):
        if value is not None and value.tzinfo is None:
            raise HTTPException(status_code=422, detail=f"{name} must include a timezone")
    try:
        items, next_cursor = JobService(session).list_jobs(
            statuses=status,
            kinds=kind,
            feature_view=feature_view,
            created_after=created_after,
            created_before=created_before,
            cursor=cursor,
            limit=limit,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"items": [serialize_job(job) for job in items], "next_cursor": next_cursor}


@app.get("/v1/jobs/{job_id}", response_model=JobResponse)
def get_job(job_id: str, session: Session = Depends(get_session)) -> dict[str, Any]:
    try:
        return serialize_job(JobService(session).get(job_id))
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc).strip("'")) from exc


@app.get("/v1/jobs/{job_id}/attempts", response_model=JobAttemptPage)
def get_job_attempts(
    job_id: str,
    cursor: str | None = None,
    limit: int = Query(default=50, ge=1, le=200),
    session: Session = Depends(get_session),
) -> dict[str, Any]:
    try:
        items, next_cursor = JobService(session).attempts(job_id, cursor=cursor, limit=limit)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc).strip("'")) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"items": [serialize_attempt(item) for item in items], "next_cursor": next_cursor}


@app.get("/v1/jobs/{job_id}/partitions", response_model=JobPartitionPage)
def get_job_partitions(
    job_id: str,
    cursor: str | None = None,
    limit: int = Query(default=50, ge=1, le=200),
    session: Session = Depends(get_session),
) -> dict[str, Any]:
    try:
        items, next_cursor = JobService(session).partitions(job_id, cursor=cursor, limit=limit)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc).strip("'")) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"items": [serialize_partition(item) for item in items], "next_cursor": next_cursor}


@app.get("/v1/jobs/{job_id}/result")
def get_job_result(
    job_id: str,
    session: Session = Depends(get_session),
    artifacts: ArtifactStorage = Depends(get_artifact_storage),
) -> StreamingResponse:
    try:
        job = JobService(session).get(job_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc).strip("'")) from exc
    expires_at = job.artifact_expires_at
    if expires_at is not None and expires_at.tzinfo is None:
        expires_at = expires_at.replace(tzinfo=UTC)
    if job.artifacts_cleaned_at is not None or (
        expires_at is not None and expires_at <= datetime.now(UTC)
    ):
        raise HTTPException(status_code=410, detail="job result has expired")
    if job.status != "succeeded" or not job.result_uri or not job.result_metadata:
        raise HTTPException(status_code=409, detail="job has no completed downloadable result")
    if not artifacts.exists(job.result_uri):
        raise HTTPException(status_code=409, detail="job result artifact is unavailable")
    filename = f"historical-query-{job.id}.parquet"
    return StreamingResponse(
        artifacts.iter_bytes(job.result_uri),
        media_type=str(job.result_metadata["content_type"]),
        headers={
            "Content-Disposition": f'attachment; filename="{filename}"',
            "Content-Length": str(job.result_metadata["byte_size"]),
        },
    )


@app.post("/v1/jobs/{job_id}:cancel", response_model=JobResponse)
def cancel_job(
    job_id: str,
    request: JobCancellationRequest | None = Body(default=None),
    session: Session = Depends(get_session),
) -> dict[str, Any]:
    try:
        return serialize_job(
            JobService(session).cancel(job_id, request.reason if request else None)
        )
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc).strip("'")) from exc
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.post("/v1/jobs/{job_id}:retry", response_model=JobResponse)
def retry_job(job_id: str, session: Session = Depends(get_session)) -> dict[str, Any]:
    try:
        return serialize_job(JobService(session).retry(job_id))
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc).strip("'")) from exc
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.post("/v1/schedules", status_code=201, response_model=ScheduleResponse)
def create_schedule(
    request: ScheduleCreate, session: Session = Depends(get_session)
) -> dict[str, Any]:
    return serialize_schedule(ScheduleService(session).create(request))


@app.get("/v1/schedules", response_model=list[ScheduleResponse])
def list_schedules(
    include_deleted: bool = False, session: Session = Depends(get_session)
) -> list[dict[str, Any]]:
    return [
        serialize_schedule(schedule)
        for schedule in ScheduleService(session).list(include_deleted=include_deleted)
    ]


def _schedule_or_404(session: Session, schedule_id: str) -> Any:
    try:
        return ScheduleService(session).get(schedule_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc).strip("'")) from exc


@app.get("/v1/schedules/{schedule_id}", response_model=ScheduleResponse)
def get_schedule(schedule_id: str, session: Session = Depends(get_session)) -> dict[str, Any]:
    return serialize_schedule(_schedule_or_404(session, schedule_id))


@app.patch("/v1/schedules/{schedule_id}", response_model=ScheduleResponse)
def patch_schedule(
    schedule_id: str, patch: SchedulePatch, session: Session = Depends(get_session)
) -> dict[str, Any]:
    _schedule_or_404(session, schedule_id)
    return serialize_schedule(ScheduleService(session).patch(schedule_id, patch))


@app.post("/v1/schedules/{schedule_id}:pause", response_model=ScheduleResponse)
def pause_schedule(schedule_id: str, session: Session = Depends(get_session)) -> dict[str, Any]:
    _schedule_or_404(session, schedule_id)
    return serialize_schedule(ScheduleService(session).pause(schedule_id))


@app.post("/v1/schedules/{schedule_id}:resume", response_model=ScheduleResponse)
def resume_schedule(schedule_id: str, session: Session = Depends(get_session)) -> dict[str, Any]:
    _schedule_or_404(session, schedule_id)
    return serialize_schedule(ScheduleService(session).resume(schedule_id))


@app.delete("/v1/schedules/{schedule_id}", response_model=ScheduleResponse)
def delete_schedule(schedule_id: str, session: Session = Depends(get_session)) -> dict[str, Any]:
    _schedule_or_404(session, schedule_id)
    return serialize_schedule(ScheduleService(session).delete(schedule_id))


def run() -> None:
    uvicorn.run("feature_store.api:app", host="0.0.0.0", port=8000)


if __name__ == "__main__":
    run()
