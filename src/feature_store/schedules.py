from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

from croniter import CroniterBadCronError, CroniterBadDateError, croniter
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from feature_store.config import Settings, get_settings
from feature_store.db import JobRecord, ScheduleRecord
from feature_store.jobs import JobService
from feature_store.models import (
    BackfillScheduleDefinition,
    IncrementalMaterializationRequest,
    JobKind,
    JobStatus,
    MaterializationScheduleDefinition,
    ScheduleCreate,
    ScheduleDefinition,
    ScheduleKind,
    SchedulePatch,
    ScheduleState,
)
from feature_store.observability import METRICS, Metrics
from feature_store.registry import Registry

ACTIVE_JOB_STATUSES = (JobStatus.PENDING, JobStatus.RETRYING, JobStatus.RUNNING)


def _utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def validate_cron(expression: str) -> str:
    normalized = " ".join(expression.split())
    if expression.lstrip().startswith("@") or len(normalized.split(" ")) != 5:
        raise ValueError(
            "cron must be a five-field expression; aliases and seconds are unsupported"
        )
    try:
        iterator = croniter(normalized, datetime(2024, 1, 1, tzinfo=UTC))
        iterator.get_next(datetime)
    except (CroniterBadCronError, CroniterBadDateError, KeyError, ValueError) as exc:
        raise ValueError("cron must be a valid five-field UTC expression") from exc
    return normalized


def next_occurrence(expression: str, after: datetime) -> datetime:
    try:
        return _utc(croniter(expression, _utc(after)).get_next(datetime))
    except (CroniterBadCronError, CroniterBadDateError, KeyError, ValueError) as exc:
        raise ValueError("cron has no future occurrence") from exc


def latest_due_occurrence(expression: str, due_at: datetime, now: datetime) -> datetime:
    """Return the latest occurrence in the inclusive [due_at, now] due range."""
    current = _utc(due_at)
    observed_at = _utc(now)
    if current > observed_at:
        raise ValueError("schedule is not due")
    # croniter's previous occurrence is strict, so one microsecond makes a boundary inclusive.
    latest = _utc(croniter(expression, observed_at + timedelta(microseconds=1)).get_prev(datetime))
    return max(current, latest)


def serialize_schedule(schedule: ScheduleRecord) -> dict[str, Any]:
    return {
        "id": schedule.id,
        "name": schedule.name,
        "cron": schedule.cron,
        "timezone": "UTC",
        "definition": schedule.definition,
        "state": schedule.state,
        "next_run_at": _utc(schedule.next_run_at) if schedule.next_run_at else None,
        "last_scheduled_at": (
            _utc(schedule.last_scheduled_at) if schedule.last_scheduled_at else None
        ),
        "last_job_id": schedule.last_job_id,
        "created_at": _utc(schedule.created_at),
        "updated_at": _utc(schedule.updated_at),
        "deleted_at": _utc(schedule.deleted_at) if schedule.deleted_at else None,
    }


class ScheduleService:
    def __init__(self, session: Session):
        self.session = session

    def create(self, request: ScheduleCreate, *, now: datetime | None = None) -> ScheduleRecord:
        created_at = _utc(now or datetime.now(UTC))
        cron = validate_cron(request.cron)
        self._validate_feature_view(request.definition.feature_view)
        record = ScheduleRecord(
            name=request.name,
            cron=cron,
            kind=request.definition.kind,
            feature_view=request.definition.feature_view,
            definition=request.definition.model_dump(mode="json", exclude_none=True),
            state=ScheduleState.ACTIVE,
            next_run_at=next_occurrence(cron, created_at),
            created_at=created_at,
            updated_at=created_at,
        )
        self.session.add(record)
        try:
            self.session.commit()
        except IntegrityError as exc:
            self.session.rollback()
            raise ValueError(f"schedule name already exists: {request.name}") from exc
        self.session.refresh(record)
        return record

    def list(self, *, include_deleted: bool = False) -> list[ScheduleRecord]:
        statement = select(ScheduleRecord).order_by(ScheduleRecord.name)
        if not include_deleted:
            statement = statement.where(ScheduleRecord.state != ScheduleState.DELETED)
        return list(self.session.scalars(statement))

    def get(self, schedule_id_or_name: str, *, include_deleted: bool = True) -> ScheduleRecord:
        record = self.session.get(ScheduleRecord, schedule_id_or_name)
        if record is None:
            record = self.session.scalar(
                select(ScheduleRecord).where(ScheduleRecord.name == schedule_id_or_name)
            )
        if record is None or (not include_deleted and record.state == ScheduleState.DELETED):
            raise KeyError(f"unknown schedule: {schedule_id_or_name}")
        return record

    def patch(
        self, schedule_id_or_name: str, patch: SchedulePatch, *, now: datetime | None = None
    ) -> ScheduleRecord:
        record = self.get(schedule_id_or_name)
        self._mutable(record)
        if "window_seconds" in patch.model_fields_set and record.kind != ScheduleKind.BACKFILL:
            raise ValueError("window_seconds is only valid for backfill schedules")
        if (
            "lookback_seconds" in patch.model_fields_set
            and record.kind != ScheduleKind.MATERIALIZATION
        ):
            raise ValueError("lookback_seconds is only valid for materialization schedules")
        definition = dict(record.definition)
        if patch.window_seconds is not None:
            definition["window_seconds"] = patch.window_seconds
        if "lookback_seconds" in patch.model_fields_set:
            definition["lookback_seconds"] = patch.lookback_seconds
        record.definition = self._parse_definition(definition).model_dump(
            mode="json", exclude_none=True
        )
        if patch.cron is not None:
            record.cron = validate_cron(patch.cron)
        changed_at = _utc(now or datetime.now(UTC))
        record.updated_at = changed_at
        if record.state == ScheduleState.ACTIVE:
            record.next_run_at = next_occurrence(record.cron, changed_at)
        self.session.commit()
        self.session.refresh(record)
        return record

    def pause(self, schedule_id_or_name: str, *, now: datetime | None = None) -> ScheduleRecord:
        record = self.get(schedule_id_or_name)
        self._mutable(record)
        if record.state == ScheduleState.PAUSED:
            return record
        record.state = ScheduleState.PAUSED
        record.next_run_at = None
        record.updated_at = _utc(now or datetime.now(UTC))
        self.session.commit()
        self.session.refresh(record)
        return record

    def resume(self, schedule_id_or_name: str, *, now: datetime | None = None) -> ScheduleRecord:
        record = self.get(schedule_id_or_name)
        self._mutable(record)
        resumed_at = _utc(now or datetime.now(UTC))
        record.state = ScheduleState.ACTIVE
        record.next_run_at = next_occurrence(record.cron, resumed_at)
        record.updated_at = resumed_at
        self.session.commit()
        self.session.refresh(record)
        return record

    def delete(self, schedule_id_or_name: str, *, now: datetime | None = None) -> ScheduleRecord:
        record = self.get(schedule_id_or_name)
        if record.state == ScheduleState.DELETED:
            return record
        deleted_at = _utc(now or datetime.now(UTC))
        record.state = ScheduleState.DELETED
        record.next_run_at = None
        record.deleted_at = deleted_at
        record.updated_at = deleted_at
        self.session.commit()
        self.session.refresh(record)
        return record

    def _validate_feature_view(self, feature_view: str) -> None:
        view = Registry(self.session).feature_view(feature_view)
        if feature_view != view.ref:
            raise ValueError("feature_view must pin an exact version")

    @staticmethod
    def _parse_definition(value: dict[str, Any]) -> ScheduleDefinition:
        if value.get("kind") == ScheduleKind.BACKFILL:
            return BackfillScheduleDefinition.model_validate(value)
        return MaterializationScheduleDefinition.model_validate(value)

    @staticmethod
    def _mutable(record: ScheduleRecord) -> None:
        if record.state == ScheduleState.DELETED:
            raise ValueError("deleted schedules cannot be changed")


class Scheduler:
    def __init__(
        self,
        session: Session,
        *,
        settings: Settings | None = None,
        metrics: Metrics = METRICS,
    ):
        self.session = session
        self.settings = settings or get_settings()
        self.metrics = metrics

    def poll(self, *, now: datetime | None = None, limit: int = 100) -> int:
        observed_at = _utc(now or datetime.now(UTC))
        schedules = list(
            self.session.scalars(
                select(ScheduleRecord)
                .where(
                    ScheduleRecord.state == ScheduleState.ACTIVE,
                    ScheduleRecord.next_run_at.is_not(None),
                    ScheduleRecord.next_run_at <= observed_at,
                )
                .order_by(ScheduleRecord.next_run_at)
                .limit(limit)
                .with_for_update(skip_locked=True)
            )
        )
        outcomes: list[str] = []
        for schedule in schedules:
            try:
                outcomes.append(self._evaluate(schedule, observed_at))
            except Exception:
                self.session.rollback()
                self.metrics.schedule_evaluations.labels("error").inc()
                raise
        self.session.commit()
        for outcome in outcomes:
            self.metrics.schedule_evaluations.labels(outcome).inc()
        return outcomes.count("enqueued")

    def _evaluate(self, schedule: ScheduleRecord, now: datetime) -> str:
        assert schedule.next_run_at is not None
        scheduled_for = latest_due_occurrence(schedule.cron, schedule.next_run_at, now)
        next_run = next_occurrence(schedule.cron, now)
        active = self.session.scalar(
            select(JobRecord).where(
                JobRecord.schedule_id == schedule.id,
                JobRecord.status.in_(ACTIVE_JOB_STATUSES),
            )
        )
        if active is not None:
            schedule.next_run_at = next_run
            schedule.updated_at = now
            return "active_suppressed"

        definition = ScheduleService._parse_definition(schedule.definition)
        if isinstance(definition, BackfillScheduleDefinition):
            job = JobRecord(
                kind=JobKind.BACKFILL,
                status=JobStatus.PENDING,
                payload={
                    "feature_view": definition.feature_view,
                    "start": (
                        scheduled_for - timedelta(seconds=definition.window_seconds)
                    ).isoformat(),
                    "end": scheduled_for.isoformat(),
                },
                checkpoints=[],
                max_attempts=self.settings.job_max_attempts,
                schedule_id=schedule.id,
                scheduled_for=scheduled_for,
                total_units=JobService._total_units(
                    JobKind.BACKFILL,
                    {
                        "start": (
                            scheduled_for - timedelta(seconds=definition.window_seconds)
                        ).isoformat(),
                        "end": scheduled_for.isoformat(),
                    },
                ),
                progress_updated_at=now,
            )
            self.session.add(job)
            self.session.flush()
            JobService(self.session, self.settings)._associate_feature_views(
                job.id, [definition.feature_view]
            )
        else:
            job = JobService(self.session, self.settings).create_incremental_materialization(
                IncrementalMaterializationRequest(
                    feature_view=definition.feature_view,
                    end=scheduled_for,
                    lookback_seconds=definition.lookback_seconds,
                ),
                now=now,
                commit=False,
                schedule_id=schedule.id,
                scheduled_for=scheduled_for,
            )
            if job.schedule_id != schedule.id:
                schedule.next_run_at = next_run
                schedule.updated_at = now
                return "materialization_suppressed"
        schedule.last_scheduled_at = scheduled_for
        schedule.last_job_id = job.id
        schedule.next_run_at = next_run
        schedule.updated_at = now
        return "enqueued"
