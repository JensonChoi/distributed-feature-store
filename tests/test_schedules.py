from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError
from sqlalchemy.orm import Session

from feature_store.db import JobRecord, ScheduleRecord
from feature_store.jobs import JobService, serialize_job
from feature_store.models import (
    BackfillScheduleDefinition,
    IncrementalMaterializationRequest,
    JobStatus,
    MaterializationScheduleDefinition,
    RegistryManifest,
    ScheduleCreate,
    SchedulePatch,
    ScheduleState,
)
from feature_store.registry import Registry
from feature_store.schedules import (
    Scheduler,
    ScheduleService,
    next_occurrence,
    validate_cron,
)


def utc(value: datetime | None) -> datetime:
    assert value is not None
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def create_backfill(
    session: Session, manifest: RegistryManifest, *, now: datetime, cron: str = "*/5 * * * *"
) -> ScheduleRecord:
    Registry(session).apply(manifest)
    return ScheduleService(session).create(
        ScheduleCreate(
            name="recent_account_stats",
            cron=cron,
            definition=BackfillScheduleDefinition(
                feature_view="account_stats@1.0.0", window_seconds=3600
            ),
        ),
        now=now,
    )


@pytest.mark.parametrize(
    "expression",
    ["@hourly", "0 * * *", "0 0 * * * *", "61 * * * *", "0 0 31 2 *"],
)
def test_cron_rejects_aliases_wrong_field_counts_and_impossible_values(expression: str) -> None:
    with pytest.raises(ValueError):
        validate_cron(expression)


def test_cron_uses_strict_utc_minute_boundaries() -> None:
    boundary = datetime(2025, 1, 1, 12, 0, tzinfo=UTC)
    assert next_occurrence("0 * * * *", boundary) == boundary + timedelta(hours=1)
    assert next_occurrence("*/5 * * * *", boundary + timedelta(seconds=1)) == datetime(
        2025, 1, 1, 12, 5, tzinfo=UTC
    )


def test_schedule_contracts_validate_names_modes_and_limits() -> None:
    with pytest.raises(ValidationError):
        ScheduleCreate(
            name="Bad Name",
            cron="* * * * *",
            definition=BackfillScheduleDefinition(feature_view="view@1.0.0", window_seconds=1),
        )
    with pytest.raises(ValidationError):
        BackfillScheduleDefinition(feature_view="view@1.0.0", window_seconds=0)
    with pytest.raises(ValidationError):
        MaterializationScheduleDefinition(
            feature_view="view@1.0.0", lookback_seconds=2_592_001
        )


def test_backfill_scheduler_coalesces_downtime_and_suppresses_active_job(
    session: Session, manifest: RegistryManifest
) -> None:
    created_at = datetime(2025, 1, 1, 0, 0, tzinfo=UTC)
    schedule = create_backfill(session, manifest, now=created_at)
    assert utc(schedule.next_run_at) == created_at + timedelta(minutes=5)

    observed_at = created_at + timedelta(minutes=17)
    assert Scheduler(session).poll(now=observed_at) == 1
    job = session.get(JobRecord, schedule.last_job_id)
    assert job is not None
    assert job.schedule_id == schedule.id
    assert job.scheduled_for is not None
    assert utc(job.scheduled_for) == created_at + timedelta(minutes=15)
    assert job.payload == {
        "feature_view": "account_stats@1.0.0",
        "start": "2024-12-31T23:15:00+00:00",
        "end": "2025-01-01T00:15:00+00:00",
    }
    assert utc(schedule.next_run_at) == created_at + timedelta(minutes=20)
    assert serialize_job(job)["schedule_id"] == schedule.id

    assert Scheduler(session).poll(now=created_at + timedelta(minutes=26)) == 0
    session.refresh(schedule)
    assert utc(schedule.next_run_at) == created_at + timedelta(minutes=30)
    assert schedule.last_job_id == job.id

    job.status = JobStatus.SUCCEEDED
    session.commit()
    assert Scheduler(session).poll(now=created_at + timedelta(minutes=30)) == 1
    session.refresh(schedule)
    assert schedule.last_job_id != job.id
    assert schedule.last_scheduled_at is not None
    assert utc(schedule.last_scheduled_at) == created_at + timedelta(minutes=30)


def test_incremental_schedule_reuses_feature_view_coalescing_without_relabeling(
    session: Session, manifest: RegistryManifest
) -> None:
    Registry(session).apply(manifest)
    start = datetime(2025, 1, 1, tzinfo=UTC)
    schedule = ScheduleService(session).create(
        ScheduleCreate(
            name="refresh_account_stats",
            cron="*/5 * * * *",
            definition=MaterializationScheduleDefinition(
                feature_view="account_stats@1.0.0", lookback_seconds=120
            ),
        ),
        now=start,
    )
    manual = JobService(session).create_incremental_materialization(
        IncrementalMaterializationRequest(feature_view="account_stats@1.0.0"), now=start
    )

    assert Scheduler(session).poll(now=start + timedelta(minutes=5)) == 0
    assert manual.schedule_id is None
    session.refresh(schedule)
    assert schedule.last_job_id is None
    assert utc(schedule.next_run_at) == start + timedelta(minutes=10)

    manual.status = JobStatus.SUCCEEDED
    session.commit()
    assert Scheduler(session).poll(now=start + timedelta(minutes=10)) == 1
    session.refresh(schedule)
    generated = session.get(JobRecord, schedule.last_job_id)
    assert generated is not None
    assert generated.payload["mode"] == "incremental"
    assert generated.payload["end"] == "2025-01-01T00:10:00+00:00"
    assert generated.payload["lookback_seconds"] == 120


def test_pause_resume_patch_delete_and_global_name_reservation(
    session: Session, manifest: RegistryManifest
) -> None:
    now = datetime(2025, 1, 1, tzinfo=UTC)
    schedule = create_backfill(session, manifest, now=now)
    service = ScheduleService(session)

    paused = service.pause(schedule.id, now=now + timedelta(minutes=1))
    assert paused.state == ScheduleState.PAUSED
    assert paused.next_run_at is None
    paused = service.patch(
        schedule.id,
        SchedulePatch(cron="0 * * * *", window_seconds=7200),
        now=now + timedelta(minutes=2),
    )
    assert paused.next_run_at is None
    assert paused.definition["window_seconds"] == 7200
    with pytest.raises(ValueError, match="lookback_seconds"):
        service.patch(schedule.id, SchedulePatch(lookback_seconds=1), now=now)

    resumed = service.resume(schedule.id, now=now + timedelta(minutes=3))
    assert resumed.next_run_at is not None
    assert utc(resumed.next_run_at) == now + timedelta(hours=1)
    deleted = service.delete(schedule.id, now=now + timedelta(minutes=4))
    assert deleted.state == ScheduleState.DELETED
    assert service.list() == []
    assert service.list(include_deleted=True) == [deleted]
    with pytest.raises(ValueError, match="deleted"):
        service.resume(schedule.id, now=now + timedelta(minutes=5))
    with pytest.raises(ValueError, match="already exists"):
        service.create(
            ScheduleCreate(
                name=schedule.name,
                cron="* * * * *",
                definition=BackfillScheduleDefinition(
                    feature_view="account_stats@1.0.0", window_seconds=1
                ),
            ),
            now=now,
        )


def test_retry_refuses_to_create_two_active_jobs_for_one_schedule(
    session: Session, manifest: RegistryManifest
) -> None:
    now = datetime(2025, 1, 1, tzinfo=UTC)
    schedule = create_backfill(session, manifest, now=now, cron="* * * * *")
    Scheduler(session).poll(now=now + timedelta(minutes=1))
    first = session.get(JobRecord, schedule.last_job_id)
    assert first is not None
    first.status = JobStatus.FAILED
    session.commit()
    Scheduler(session).poll(now=now + timedelta(minutes=2))
    with pytest.raises(ValueError, match="another job"):
        JobService(session).retry(first.id)
