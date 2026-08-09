from __future__ import annotations

from collections.abc import Iterator
from datetime import datetime
from pathlib import Path
from typing import Any, cast

import httpx
import yaml

from feature_store.config import get_settings
from feature_store.models import (
    ApplyResult,
    HistoricalQuery,
    IncrementalMaterializationRequest,
    JobAttemptPage,
    JobKind,
    JobPage,
    JobPartitionPage,
    JobRequest,
    JobResponse,
    JobStatus,
    Observation,
    OnlineQuery,
    QueryResponse,
    RegistryActivationRequest,
    RegistryDeprecationRequest,
    RegistryDescriptor,
    RegistryManifest,
    RegistryMetadataPatch,
    RegistryMetadataUpdate,
    RegistryPlan,
    RegistryTarget,
    ScheduleCreate,
    ScheduleDefinition,
    SchedulePatch,
    ScheduleResponse,
)


class FeatureStoreClient:
    def __init__(
        self,
        base_url: str | None = None,
        *,
        timeout: float = 30.0,
        transport: httpx.BaseTransport | None = None,
    ):
        self._client = httpx.Client(
            base_url=base_url or get_settings().api_url,
            timeout=timeout,
            transport=transport,
        )

    def __enter__(self) -> FeatureStoreClient:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        self._client.close()

    def apply(self, manifest: RegistryManifest) -> ApplyResult:
        response = self._client.post("/v1/registry/apply", json=manifest.model_dump(mode="json"))
        response.raise_for_status()
        return ApplyResult.model_validate(response.json())

    def apply_file(self, path: str | Path) -> ApplyResult:
        return self.apply(self._manifest_file(path))

    def validate(self, manifest: RegistryManifest) -> RegistryPlan:
        response = self._client.post("/v1/registry/validate", json=manifest.model_dump(mode="json"))
        response.raise_for_status()
        return RegistryPlan.model_validate(response.json())

    def validate_file(self, path: str | Path) -> RegistryPlan:
        return self.validate(self._manifest_file(path))

    def plan(self, manifest: RegistryManifest) -> RegistryPlan:
        response = self._client.post("/v1/registry/plan", json=manifest.model_dump(mode="json"))
        response.raise_for_status()
        return RegistryPlan.model_validate(response.json())

    def plan_file(self, path: str | Path) -> RegistryPlan:
        return self.plan(self._manifest_file(path))

    def list_registry(self, kind: str | None = None) -> list[dict[str, Any]]:
        response = self._client.get("/v1/registry", params={"kind": kind} if kind else None)
        response.raise_for_status()
        return cast(list[dict[str, Any]], response.json())

    def describe_registry_object(self, target: RegistryTarget) -> RegistryDescriptor:
        response = self._client.get(
            "/v1/registry/object",
            params=target.model_dump(mode="json", exclude_none=True),
        )
        response.raise_for_status()
        return RegistryDescriptor.model_validate(response.json())

    def patch_registry_metadata(
        self, target: RegistryTarget, patch: RegistryMetadataPatch
    ) -> RegistryDescriptor:
        update = RegistryMetadataUpdate(target=target, patch=patch)
        response = self._client.patch(
            "/v1/registry/object/metadata", json=update.model_dump(mode="json")
        )
        response.raise_for_status()
        return RegistryDescriptor.model_validate(response.json())

    def deprecate_registry_object(
        self,
        target: RegistryTarget,
        *,
        message: str | None = None,
        replacement: RegistryTarget | None = None,
    ) -> RegistryDescriptor:
        request = RegistryDeprecationRequest(
            target=target, message=message, replacement=replacement
        )
        response = self._client.post(
            "/v1/registry/object:deprecate",
            json=request.model_dump(mode="json"),
        )
        response.raise_for_status()
        return RegistryDescriptor.model_validate(response.json())

    def activate_registry_object(self, target: RegistryTarget) -> RegistryDescriptor:
        request = RegistryActivationRequest(target=target)
        response = self._client.post(
            "/v1/registry/object:activate", json=request.model_dump(mode="json")
        )
        response.raise_for_status()
        return RegistryDescriptor.model_validate(response.json())

    # Short aliases keep interactive SDK usage focused while retaining explicit method names.
    describe_registry = describe_registry_object
    update_registry_metadata = patch_registry_metadata
    deprecate_registry = deprecate_registry_object
    activate_registry = activate_registry_object
    reactivate_registry_object = activate_registry_object

    def get_online_features(
        self,
        entities: list[dict[str, Any]],
        *,
        features: list[str] | None = None,
        feature_service: str | None = None,
    ) -> QueryResponse:
        query = OnlineQuery(
            entities=entities, features=features or [], feature_service=feature_service
        )
        response = self._client.post("/v1/online-features:read", json=query.model_dump(mode="json"))
        response.raise_for_status()
        return QueryResponse.model_validate(response.json())

    def get_historical_features(
        self,
        observations: list[Observation | dict[str, Any]],
        *,
        features: list[str] | None = None,
        feature_service: str | None = None,
    ) -> QueryResponse | JobResponse:
        parsed = [Observation.model_validate(item) for item in observations]
        query = HistoricalQuery(
            observations=parsed, features=features or [], feature_service=feature_service
        )
        response = self._client.post(
            "/v1/historical-features:query", json=query.model_dump(mode="json")
        )
        response.raise_for_status()
        if response.status_code == 202:
            return JobResponse.model_validate(response.json())
        return QueryResponse.model_validate(response.json())

    def download_job_result(
        self, job_id: str, output: str | Path, *, chunk_size: int = 1024 * 1024
    ) -> Path:
        path = Path(output)
        with self._client.stream("GET", f"/v1/jobs/{job_id}/result") as response:
            response.raise_for_status()
            with path.open("wb") as destination:
                for chunk in response.iter_bytes(chunk_size=chunk_size):
                    destination.write(chunk)
        return path

    def backfill(self, feature_view: str, start: datetime, end: datetime) -> JobResponse:
        return self._create_job("backfills", feature_view, start, end)

    def materialize(self, feature_view: str, start: datetime, end: datetime) -> JobResponse:
        return self._create_job("materializations", feature_view, start, end)

    def materialize_incremental(
        self,
        feature_view: str,
        *,
        end: datetime | None = None,
        lookback_seconds: int | None = None,
    ) -> dict[str, Any]:
        request = IncrementalMaterializationRequest(
            feature_view=feature_view,
            end=end,
            lookback_seconds=lookback_seconds,
        )
        response = self._client.post(
            "/v1/jobs/materializations:incremental",
            json=request.model_dump(mode="json", exclude_none=True),
        )
        response.raise_for_status()
        return cast(dict[str, Any], response.json())

    def job(self, job_id: str) -> JobResponse:
        response = self._client.get(f"/v1/jobs/{job_id}")
        response.raise_for_status()
        return JobResponse.model_validate(response.json())

    def jobs(
        self,
        *,
        status: list[JobStatus | str] | None = None,
        kind: list[JobKind | str] | None = None,
        feature_view: str | None = None,
        created_after: datetime | None = None,
        created_before: datetime | None = None,
        cursor: str | None = None,
        limit: int = 50,
    ) -> JobPage:
        params: dict[str, Any] = {
            "status": [str(value) for value in status or []],
            "kind": [str(value) for value in kind or []],
        }
        for key, value in (
            ("feature_view", feature_view),
            ("created_after", created_after.isoformat() if created_after else None),
            ("created_before", created_before.isoformat() if created_before else None),
            ("cursor", cursor),
        ):
            if value is not None:
                params[key] = value
        params["limit"] = limit
        response = self._client.get("/v1/jobs", params=params)
        response.raise_for_status()
        return JobPage.model_validate(response.json())

    def iter_jobs(self, **filters: Any) -> Iterator[JobResponse]:
        cursor = filters.pop("cursor", None)
        while True:
            page = self.jobs(cursor=cursor, **filters)
            yield from page.items
            if page.next_cursor is None:
                return
            cursor = page.next_cursor

    def job_attempts(
        self, job_id: str, *, cursor: str | None = None, limit: int = 50
    ) -> JobAttemptPage:
        params: dict[str, str | int] = {"limit": limit}
        if cursor is not None:
            params["cursor"] = cursor
        response = self._client.get(f"/v1/jobs/{job_id}/attempts", params=params)
        response.raise_for_status()
        return JobAttemptPage.model_validate(response.json())

    def job_partitions(
        self, job_id: str, *, cursor: str | None = None, limit: int = 50
    ) -> JobPartitionPage:
        params: dict[str, str | int] = {"limit": limit}
        if cursor is not None:
            params["cursor"] = cursor
        response = self._client.get(f"/v1/jobs/{job_id}/partitions", params=params)
        response.raise_for_status()
        return JobPartitionPage.model_validate(response.json())

    def cancel_job(self, job_id: str, reason: str | None = None) -> JobResponse:
        if reason is None:
            response = self._client.post(f"/v1/jobs/{job_id}:cancel")
        else:
            response = self._client.post(f"/v1/jobs/{job_id}:cancel", json={"reason": reason})
        response.raise_for_status()
        return JobResponse.model_validate(response.json())

    def retry_job(self, job_id: str) -> JobResponse:
        response = self._client.post(f"/v1/jobs/{job_id}:retry")
        response.raise_for_status()
        return JobResponse.model_validate(response.json())

    def create_schedule(
        self, name: str, cron: str, definition: ScheduleDefinition
    ) -> ScheduleResponse:
        request = ScheduleCreate(name=name, cron=cron, definition=definition)
        response = self._client.post("/v1/schedules", json=request.model_dump(mode="json"))
        response.raise_for_status()
        return ScheduleResponse.model_validate(response.json())

    def schedules(self, *, include_deleted: bool = False) -> list[ScheduleResponse]:
        response = self._client.get("/v1/schedules", params={"include_deleted": include_deleted})
        response.raise_for_status()
        return [ScheduleResponse.model_validate(item) for item in response.json()]

    def schedule(self, schedule_id: str) -> ScheduleResponse:
        response = self._client.get(f"/v1/schedules/{schedule_id}")
        response.raise_for_status()
        return ScheduleResponse.model_validate(response.json())

    def update_schedule(self, schedule_id: str, patch: SchedulePatch) -> ScheduleResponse:
        response = self._client.patch(
            f"/v1/schedules/{schedule_id}", json=patch.model_dump(mode="json", exclude_unset=True)
        )
        response.raise_for_status()
        return ScheduleResponse.model_validate(response.json())

    def pause_schedule(self, schedule_id: str) -> ScheduleResponse:
        return self._schedule_action(schedule_id, "pause")

    def resume_schedule(self, schedule_id: str) -> ScheduleResponse:
        return self._schedule_action(schedule_id, "resume")

    def delete_schedule(self, schedule_id: str) -> ScheduleResponse:
        response = self._client.delete(f"/v1/schedules/{schedule_id}")
        response.raise_for_status()
        return ScheduleResponse.model_validate(response.json())

    def _schedule_action(self, schedule_id: str, action: str) -> ScheduleResponse:
        response = self._client.post(f"/v1/schedules/{schedule_id}:{action}")
        response.raise_for_status()
        return ScheduleResponse.model_validate(response.json())

    def _create_job(
        self, kind: str, feature_view: str, start: datetime, end: datetime
    ) -> JobResponse:
        request = JobRequest(feature_view=feature_view, start=start, end=end)
        response = self._client.post(f"/v1/jobs/{kind}", json=request.model_dump(mode="json"))
        response.raise_for_status()
        return JobResponse.model_validate(response.json())

    @staticmethod
    def _manifest_file(path: str | Path) -> RegistryManifest:
        content = yaml.safe_load(Path(path).read_text())
        return RegistryManifest.model_validate(content)
