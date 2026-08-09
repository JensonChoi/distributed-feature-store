from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from feature_store.db import JobRecord, MaterializationState
from feature_store.jobs import JobService, serialize_job
from feature_store.models import DiscoveryResponse, JobStatus
from feature_store.registry import Registry


def _as_utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _ref(record: dict[str, Any]) -> str:
    version = f"@{record['version']}" if record.get("version") else ""
    return f"{record['kind']}:{record['name']}{version}"


class DiscoveryService:
    def __init__(self, session: Session, *, now: datetime | None = None):
        self.session = session
        self.now = _as_utc(now or datetime.now(UTC))

    def snapshot(self, *, recent_job_limit: int = 12) -> DiscoveryResponse:
        records = Registry(self.session).list_records()
        objects = [self._object(record) for record in records]
        jobs, _ = JobService(self.session).list_jobs(limit=recent_job_limit)
        active_statuses = {JobStatus.PENDING, JobStatus.RETRYING, JobStatus.RUNNING}
        views = [record for record in records if record["kind"] == "feature_view"]
        view_names = {str(record["name"]) for record in views}
        return DiscoveryResponse.model_validate(
            {
                "generated_at": self.now,
                "summary": {
                    "entities": sum(record["kind"] == "entity" for record in records),
                    "sources": sum(
                        record["kind"] in {"batch_source", "stream_source"}
                        for record in records
                    ),
                    "feature_views": len(view_names),
                    "feature_versions": len(views),
                    "features": sum(len(record["spec"].get("features", [])) for record in views),
                    "feature_services": sum(
                        record["kind"] == "feature_service" for record in records
                    ),
                    "active_jobs": self.session.scalar(
                        select(func.count())
                        .select_from(JobRecord)
                        .where(JobRecord.status.in_(active_statuses))
                    )
                    or 0,
                    "deprecated_objects": sum(
                        record["deprecation"]["status"] == "deprecated" for record in records
                    ),
                },
                "objects": objects,
                "lineage": self._lineage(records),
                "freshness": self._freshness(views),
                "recent_jobs": [serialize_job(job) for job in jobs],
            }
        )

    @staticmethod
    def _object(record: dict[str, Any]) -> dict[str, Any]:
        spec = record["spec"]
        return {
            "ref": _ref(record),
            "kind": record["kind"],
            "name": record["name"],
            "version": record.get("version"),
            "description": spec.get("description", ""),
            "status": record["deprecation"]["status"],
            "owners": record["metadata"]["owners"],
            "tags": record["metadata"]["tags"],
            "documentation_links": record["metadata"]["documentation_links"],
            "created_at": record["provenance"]["created_at"],
            "updated_at": record["updated_at"],
            "spec": spec,
        }

    @staticmethod
    def _lineage(records: list[dict[str, Any]]) -> list[dict[str, str]]:
        edges: set[tuple[str, str, str]] = set()
        for record in records:
            spec = record["spec"]
            target = _ref(record)
            if record["kind"] == "feature_view":
                edges.add((f"entity:{spec['entity']}", target, "entity"))
                edges.add((f"batch_source:{spec['batch_source']}", target, "batch input"))
                if spec.get("stream_source"):
                    edges.add(
                        (f"stream_source:{spec['stream_source']}", target, "stream input")
                    )
            elif record["kind"] == "feature_service":
                for feature in spec.get("features", []):
                    view_ref = str(feature).rsplit(":", 1)[0]
                    edges.add((f"feature_view:{view_ref}", target, "serves"))
        return [
            {"source": source, "target": target, "relationship": relationship}
            for source, target, relationship in sorted(edges)
        ]

    def _freshness(self, views: list[dict[str, Any]]) -> list[dict[str, Any]]:
        states = {
            state.feature_view: state
            for state in self.session.scalars(select(MaterializationState))
        }
        output: list[dict[str, Any]] = []
        for view in views:
            view_ref = f"{view['name']}@{view['version']}"
            state = states.get(view_ref)
            watermark = _as_utc(state.watermark) if state and state.watermark else None
            source = (
                _as_utc(state.source_freshness_at)
                if state and state.source_freshness_at
                else None
            )
            output.append(
                {
                    "feature_view": view_ref,
                    "watermark": watermark,
                    "source_freshness_at": source,
                    "watermark_age_seconds": (
                        max(0.0, (self.now - watermark).total_seconds()) if watermark else None
                    ),
                    "source_age_seconds": (
                        max(0.0, (self.now - source).total_seconds()) if source else None
                    ),
                    "active_job_id": state.active_job_id if state else None,
                    "last_successful_job_id": state.last_successful_job_id if state else None,
                }
            )
        return output
