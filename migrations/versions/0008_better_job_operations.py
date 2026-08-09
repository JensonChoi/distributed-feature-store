"""Add job discovery, progress, execution attempts, and backfill partitions."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any

import sqlalchemy as sa
from alembic import op

revision = "0008"
down_revision = "0007"
branch_labels = None
depends_on = None


def _json(value: Any, fallback: Any) -> Any:
    if value is None:
        return fallback
    return json.loads(value) if isinstance(value, str) else value


def _feature_views(payload: dict[str, Any]) -> set[str]:
    views: set[str] = set()
    feature_view = payload.get("feature_view")
    if isinstance(feature_view, str):
        views.add(feature_view)
    for feature in payload.get("resolved_features", []):
        if isinstance(feature, str) and ":" in feature:
            views.add(feature.rsplit(":", 1)[0])
    return views


def _backfill_units(payload: dict[str, Any]) -> int:
    try:
        start = datetime.fromisoformat(str(payload["start"])).astimezone(UTC)
        end = datetime.fromisoformat(str(payload["end"])).astimezone(UTC)
    except (KeyError, TypeError, ValueError):
        return 1
    count = 0
    cursor = start
    while cursor < end:
        boundary = (cursor + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        cursor = min(end, boundary if boundary > cursor else cursor + timedelta(days=1))
        count += 1
    return count


def upgrade() -> None:
    with op.batch_alter_table("jobs") as batch:
        batch.add_column(
            sa.Column("progress_phase", sa.String(32), nullable=False, server_default="queued")
        )
        batch.add_column(
            sa.Column("completed_units", sa.Integer(), nullable=False, server_default="0")
        )
        batch.add_column(sa.Column("total_units", sa.Integer(), nullable=False, server_default="1"))
        batch.add_column(sa.Column("current_partition", sa.String(64), nullable=True))
        batch.add_column(
            sa.Column(
                "progress_updated_at",
                sa.DateTime(timezone=True),
                nullable=False,
                server_default=sa.func.now(),
            )
        )
        batch.add_column(
            sa.Column("execution_number", sa.Integer(), nullable=False, server_default="1")
        )
        batch.add_column(sa.Column("cancellation_reason", sa.Text(), nullable=True))
        batch.add_column(sa.Column("cancelled_at", sa.DateTime(timezone=True), nullable=True))
    op.create_index("ix_jobs_created_at_id", "jobs", ["created_at", "id"])

    op.create_table(
        "job_feature_views",
        sa.Column(
            "job_id", sa.String(36), sa.ForeignKey("jobs.id", ondelete="CASCADE"), primary_key=True
        ),
        sa.Column("feature_view", sa.String(160), primary_key=True),
    )
    op.create_index(
        "ix_job_feature_views_view_job", "job_feature_views", ["feature_view", "job_id"]
    )
    op.create_table(
        "job_attempts",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column(
            "job_id", sa.String(36), sa.ForeignKey("jobs.id", ondelete="CASCADE"), nullable=False
        ),
        sa.Column("execution_number", sa.Integer(), nullable=False),
        sa.Column("attempt_number", sa.Integer(), nullable=False),
        sa.Column("outcome", sa.String(32), nullable=False),
        sa.Column("worker_id", sa.String(128), nullable=False),
        sa.Column("lease_token", sa.String(36), nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("failure_kind", sa.String(32), nullable=True),
        sa.Column("error", sa.Text(), nullable=True),
        sa.CheckConstraint("execution_number > 0", name="ck_job_attempt_execution_positive"),
        sa.CheckConstraint("attempt_number > 0", name="ck_job_attempt_number_positive"),
        sa.UniqueConstraint("job_id", "execution_number", "attempt_number"),
    )
    op.create_index("ix_job_attempts_job_id", "job_attempts", ["job_id"])
    op.create_index("ix_job_attempts_outcome", "job_attempts", ["outcome"])
    op.create_index("ix_job_attempts_job_started", "job_attempts", ["job_id", "started_at", "id"])
    op.create_table(
        "job_partition_runs",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column(
            "job_id", sa.String(36), sa.ForeignKey("jobs.id", ondelete="CASCADE"), nullable=False
        ),
        sa.Column(
            "attempt_id",
            sa.String(36),
            sa.ForeignKey("job_attempts.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("lease_token", sa.String(36), nullable=False),
        sa.Column("partition_start", sa.DateTime(timezone=True), nullable=False),
        sa.Column("partition_end", sa.DateTime(timezone=True), nullable=False),
        sa.Column("status", sa.String(32), nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("row_count", sa.Integer(), nullable=True),
        sa.Column("error", sa.Text(), nullable=True),
        sa.CheckConstraint("partition_start < partition_end", name="ck_job_partition_valid_range"),
        sa.CheckConstraint("row_count IS NULL OR row_count >= 0", name="ck_job_partition_rows"),
        sa.UniqueConstraint("attempt_id", "partition_start", "partition_end"),
    )
    op.create_index("ix_job_partition_runs_job_id", "job_partition_runs", ["job_id"])
    op.create_index("ix_job_partition_runs_attempt_id", "job_partition_runs", ["attempt_id"])
    op.create_index("ix_job_partition_runs_status", "job_partition_runs", ["status"])
    op.create_index(
        "ix_job_partition_runs_job_start",
        "job_partition_runs",
        ["job_id", "partition_start", "id"],
    )

    connection = op.get_bind()
    jobs = connection.execute(
        sa.text("SELECT id, kind, status, payload, checkpoints, created_at, finished_at FROM jobs")
    ).mappings()
    for job in jobs:
        payload = _json(job["payload"], {})
        checkpoints = _json(job["checkpoints"], [])
        total = _backfill_units(payload) if job["kind"] == "backfill" else 1
        completed = (
            min(total, len(checkpoints))
            if job["kind"] == "backfill"
            else int(job["status"] == "succeeded")
        )
        phase = {
            "pending": "queued",
            "retrying": "retrying",
            "running": "running",
            "succeeded": "completed",
            "failed": "failed",
            "exhausted": "exhausted",
            "cancelled": "cancelled",
        }.get(job["status"], job["status"])
        connection.execute(
            sa.text(
                "UPDATE jobs SET progress_phase=:phase, completed_units=:completed, "
                "total_units=:total, progress_updated_at=:updated WHERE id=:job_id"
            ),
            {
                "phase": phase,
                "completed": completed,
                "total": total,
                "updated": job["finished_at"] or job["created_at"] or datetime.now(UTC),
                "job_id": job["id"],
            },
        )
        for feature_view in _feature_views(payload):
            connection.execute(
                sa.text(
                    "INSERT INTO job_feature_views (job_id, feature_view) "
                    "VALUES (:job_id, :feature_view)"
                ),
                {"job_id": job["id"], "feature_view": feature_view},
            )


def downgrade() -> None:
    op.drop_table("job_partition_runs")
    op.drop_table("job_attempts")
    op.drop_table("job_feature_views")
    op.drop_index("ix_jobs_created_at_id", table_name="jobs")
    with op.batch_alter_table("jobs") as batch:
        batch.drop_column("cancelled_at")
        batch.drop_column("cancellation_reason")
        batch.drop_column("execution_number")
        batch.drop_column("progress_updated_at")
        batch.drop_column("current_partition")
        batch.drop_column("total_units")
        batch.drop_column("completed_units")
        batch.drop_column("progress_phase")
