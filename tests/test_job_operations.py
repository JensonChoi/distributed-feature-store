from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.orm import Session

from feature_store.api import app, get_session
from feature_store.config import Settings
from feature_store.db import JobAttemptRecord, JobPartitionRunRecord
from feature_store.jobs import JobExecutor, JobService, serialize_job
from feature_store.models import JobKind, JobRequest, JobStatus, RegistryManifest
from feature_store.offline import OfflineStore
from feature_store.registry import Registry


def _client(session: Session) -> TestClient:
    def override_session() -> Any:
        yield session

    app.dependency_overrides[get_session] = override_session
    return TestClient(app)


def _request(day: int = 1, *, feature_view: str = "account_stats@1.0.0") -> JobRequest:
    start = datetime(2025, 1, day, tzinfo=UTC)
    return JobRequest(feature_view=feature_view, start=start, end=start + timedelta(days=1))


def test_observability_templates_require_supported_http_urls() -> None:
    assert Settings(job_logs_url_template="").job_logs_url_template is None
    with pytest.raises(ValidationError, match="absolute HTTP"):
        Settings(job_logs_url_template="file:///tmp/{job_id}")
    with pytest.raises(ValidationError, match="unsupported placeholder"):
        Settings(job_metrics_url_template="https://metrics.example/{worker_id}")


def test_job_list_cursor_filters_and_boundaries(session: Session) -> None:
    service = JobService(session)
    jobs = [service.create(JobKind.BACKFILL, _request(day)) for day in (1, 2, 3)]
    tied_at = datetime(2025, 2, 1, tzinfo=UTC)
    for job in jobs:
        job.created_at = tied_at
    jobs[0].status = JobStatus.FAILED
    session.commit()

    client = _client(session)
    try:
        first = client.get("/v1/jobs", params={"limit": 2})
        assert first.status_code == 200
        first_page = first.json()
        assert list(first_page) == ["items", "next_cursor"]
        assert [item["id"] for item in first_page["items"]] == sorted(
            [job.id for job in jobs], reverse=True
        )[:2]
        assert "logs" not in first_page["items"][0]["links"]
        assert "metrics" not in first_page["items"][0]["links"]
        assert "result" not in first_page["items"][0]["links"]
        second = client.get(
            "/v1/jobs", params={"limit": 2, "cursor": first_page["next_cursor"]}
        ).json()
        assert len(second["items"]) == 1
        assert second["next_cursor"] is None
        assert not ({item["id"] for item in first_page["items"]} & {second["items"][0]["id"]})

        filtered = client.get(
            "/v1/jobs",
            params=[
                ("status", "failed"),
                ("status", "succeeded"),
                ("kind", "backfill"),
                ("feature_view", "account_stats@1.0.0"),
                ("created_after", tied_at.isoformat()),
                ("created_before", (tied_at + timedelta(seconds=1)).isoformat()),
            ],
        )
        assert [item["id"] for item in filtered.json()["items"]] == [jobs[0].id]
        assert client.get("/v1/jobs", params={"cursor": "not-a-cursor"}).status_code == 400
        assert (
            client.get("/v1/jobs", params={"created_after": "2025-01-01T00:00:00"}).status_code
            == 422
        )
        assert client.get("/v1/jobs", params={"feature_view": "account_stats"}).status_code == 422
        assert client.get("/v1/jobs", params={"limit": 201}).status_code == 422
    finally:
        client.close()
        app.dependency_overrides.clear()


class _SuccessExecutor(JobExecutor):
    def _offline_append(self, job: Any, lease_token: str) -> str:
        self._require_ownership(job, lease_token)
        return ""


class _RetryableFailureExecutor(JobExecutor):
    def _offline_append(self, job: Any, lease_token: str) -> str:
        self._require_ownership(job, lease_token)
        raise RuntimeError("temporary failure")


def test_attempts_retry_cycles_cancellation_and_lease_recovery(session: Session) -> None:
    settings = Settings(job_lease_seconds=10, job_retry_base_seconds=0)
    service = JobService(session, settings)
    job = service.create_offline_append("account_stats@1.0.0", "memory://input")
    job.max_attempts = 1
    session.commit()
    first_time = datetime(2025, 1, 1, tzinfo=UTC)
    failing = _RetryableFailureExecutor(
        session, settings=settings, worker_id="worker-a", now=lambda: first_time
    )
    claimed = failing.claim_next()
    assert claimed is not None
    failing.execute(claimed)
    assert job.status == JobStatus.EXHAUSTED
    first_attempt = session.scalar(
        select(JobAttemptRecord).where(JobAttemptRecord.job_id == job.id)
    )
    assert first_attempt is not None
    assert (first_attempt.execution_number, first_attempt.attempt_number) == (1, 1)
    assert first_attempt.outcome == "failed"
    assert first_attempt.failure_kind == "retryable"

    service.retry(job.id)
    assert job.execution_number == 2
    assert job.attempt_count == 0
    second_time = datetime(2025, 1, 1, 0, 1, tzinfo=UTC)
    succeeding = _SuccessExecutor(
        session, settings=settings, worker_id="worker-b", now=lambda: second_time
    )
    claimed = succeeding.claim_next()
    assert claimed is not None
    succeeding.execute(claimed)
    attempts, cursor = service.attempts(job.id)
    assert cursor is None
    assert [(item.execution_number, item.attempt_number) for item in attempts] == [(2, 1), (1, 1)]
    assert attempts[0].outcome == "succeeded"
    assert service.partitions(job.id) == ([], None)

    cancellable = service.create_offline_append("account_stats@1.0.0", "memory://cancel")
    running = succeeding.claim_next(now=datetime(2025, 1, 2, tzinfo=UTC))
    assert running is not None and running.id == cancellable.id
    service.cancel(cancellable.id, "operator requested")
    cancelled_attempt = service.attempts(cancellable.id)[0][0]
    assert cancelled_attempt.outcome == "cancelled"
    assert cancellable.cancellation_reason == "operator requested"
    assert cancellable.cancelled_at is not None

    reclaimable = service.create_offline_append("account_stats@1.0.0", "memory://lease")
    first = succeeding.claim_next(now=datetime(2025, 1, 3, tzinfo=UTC))
    assert first is not None and first.id == reclaimable.id
    reclaimed = _SuccessExecutor(session, settings=settings, worker_id="worker-c").claim_next(
        now=datetime(2025, 1, 3, tzinfo=UTC) + timedelta(seconds=11)
    )
    assert reclaimed is not None and reclaimed.id == reclaimable.id
    lease_attempts = service.attempts(reclaimable.id)[0]
    assert [item.outcome for item in lease_attempts] == ["running", "lease_expired"]


class _LocalOfflineStore(OfflineStore):
    def __init__(self, root: Path):
        super().__init__()
        self.root = root

    def view_uri(self, view_ref: str) -> str:
        return str(self.root / "views" / view_ref.replace("@", "_"))


def test_backfill_progress_partitions_and_observability_links(
    tmp_path: Path, session: Session, manifest: RegistryManifest
) -> None:
    offline = _LocalOfflineStore(tmp_path)
    source_uri = str(tmp_path / "source")
    changed = manifest.model_copy(deep=True)
    changed.batch_sources[0].uri = source_uri
    Registry(session).apply(changed)
    start = datetime(2025, 1, 1, 12, tzinfo=UTC)
    offline.append(
        source_uri,
        pa.Table.from_pylist(
            [
                {
                    "account_id": "a",
                    "event_timestamp": start + timedelta(minutes=1),
                    "event_id": "one",
                    "amount": 1.0,
                },
                {
                    "account_id": "b",
                    "event_timestamp": start + timedelta(days=1, minutes=1),
                    "event_id": "two",
                    "amount": 2.0,
                },
            ]
        ),
    )
    settings = Settings(
        job_logs_url_template="https://logs.example/search?job={job_id}&view={feature_view}",
        job_metrics_url_template="https://metrics.example/{kind}/{status}",
    )
    service = JobService(session, settings)
    job = service.create(
        JobKind.BACKFILL,
        JobRequest(
            feature_view="account_stats@1.0.0",
            start=start,
            end=start + timedelta(days=1, hours=1),
        ),
    )
    executor = JobExecutor(session, offline=offline, settings=settings)
    claimed = executor.claim_next()
    assert claimed is not None
    executor.execute(claimed)

    response = serialize_job(job, settings)
    assert response["feature_views"] == ["account_stats@1.0.0"]
    assert response["progress"] | {"updated_at": None} == {
        "phase": "completed",
        "completed_units": 2,
        "total_units": 2,
        "percentage": 100.0,
        "current_partition": None,
        "updated_at": None,
    }
    assert "account_stats%401.0.0" in response["links"]["logs"]
    assert response["links"]["metrics"].endswith("/backfill/succeeded")
    partitions = session.scalars(
        select(JobPartitionRunRecord).where(JobPartitionRunRecord.job_id == job.id)
    ).all()
    assert len(partitions) == 2
    assert [partition.status for partition in partitions] == ["succeeded", "succeeded"]
    assert sum(partition.row_count or 0 for partition in partitions) == 2
