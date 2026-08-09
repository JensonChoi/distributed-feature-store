"""Add durable UTC schedules and job provenance."""

import sqlalchemy as sa
from alembic import op

revision = "0007"
down_revision = "0006"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "schedules",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("name", sa.String(63), nullable=False),
        sa.Column("cron", sa.String(128), nullable=False),
        sa.Column("kind", sa.String(32), nullable=False),
        sa.Column("feature_view", sa.String(160), nullable=False),
        sa.Column("definition", sa.JSON(), nullable=False),
        sa.Column("state", sa.String(32), nullable=False),
        sa.Column("next_run_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_scheduled_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_job_id", sa.String(36), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("deleted_at", sa.DateTime(timezone=True), nullable=True),
        sa.UniqueConstraint("name"),
    )
    for column in ("name", "kind", "feature_view", "state", "next_run_at"):
        op.create_index(f"ix_schedules_{column}", "schedules", [column])
    with op.batch_alter_table("jobs") as batch:
        batch.add_column(sa.Column("schedule_id", sa.String(36), nullable=True))
        batch.add_column(sa.Column("scheduled_for", sa.DateTime(timezone=True), nullable=True))
        batch.create_foreign_key("fk_jobs_schedule_id", "schedules", ["schedule_id"], ["id"])
        batch.create_index("ix_jobs_schedule_id", ["schedule_id"])
        batch.create_index("ix_jobs_scheduled_for", ["scheduled_for"])
    op.create_index(
        "uq_jobs_active_schedule",
        "jobs",
        ["schedule_id"],
        unique=True,
        sqlite_where=sa.text(
            "schedule_id IS NOT NULL AND status IN ('pending', 'retrying', 'running')"
        ),
        postgresql_where=sa.text(
            "schedule_id IS NOT NULL AND status IN ('pending', 'retrying', 'running')"
        ),
    )


def downgrade() -> None:
    op.drop_index("uq_jobs_active_schedule", table_name="jobs")
    with op.batch_alter_table("jobs") as batch:
        batch.drop_index("ix_jobs_scheduled_for")
        batch.drop_index("ix_jobs_schedule_id")
        batch.drop_constraint("fk_jobs_schedule_id", type_="foreignkey")
        batch.drop_column("scheduled_for")
        batch.drop_column("schedule_id")
    op.drop_table("schedules")
