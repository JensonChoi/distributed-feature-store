from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import httpx

from feature_store.models import (
    BackfillScheduleDefinition,
    DataQualitySummary,
    RegistryManifest,
    RegistryMetadataPatch,
    RegistryTarget,
)
from feature_store.sdk import FeatureStoreClient


def _job_response(job_id: str, *, status: str = "pending") -> dict[str, object]:
    return {
        "id": job_id,
        "kind": "backfill",
        "status": status,
        "payload": {},
        "checkpoints": [],
        "error": None,
        "failure_kind": None,
        "attempt_count": 0,
        "max_attempts": 3,
        "next_attempt_at": None,
        "worker_id": None,
        "lease_expires_at": None,
        "last_heartbeat_at": None,
        "created_at": "2025-01-01T00:00:00Z",
        "started_at": None,
        "finished_at": None,
        "result": None,
    }


def test_sdk_uses_versioned_online_contract() -> None:
    captured: dict[str, object] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["path"] = request.url.path
        captured["body"] = json.loads(request.content)
        return httpx.Response(
            200,
            json={
                "resolved_features": ["account_stats@1.0.0:amount"],
                "rows": [
                    {
                        "account_id": "a",
                        "account_stats__status": "present",
                        "account_stats__amount": 10.0,
                    }
                ],
            },
        )

    with FeatureStoreClient(
        "http://feature-store", transport=httpx.MockTransport(handler)
    ) as client:
        result = client.get_online_features(
            [{"account_id": "a"}], features=["account_stats@1.0.0:amount"]
        )
    assert captured["path"] == "/v1/online-features:read"
    assert captured["body"] == {
        "entities": [{"account_id": "a"}],
        "features": ["account_stats@1.0.0:amount"],
        "feature_service": None,
    }
    assert result.rows[0]["account_stats__amount"] == 10.0


def test_sdk_creates_typed_schedule() -> None:
    captured: dict[str, object] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["path"] = request.url.path
        captured["body"] = json.loads(request.content)
        return httpx.Response(
            201,
            json={
                "id": "schedule-1",
                "name": "account_backfill",
                "cron": "0 * * * *",
                "timezone": "UTC",
                "definition": captured["body"]["definition"],  # type: ignore[index]
                "state": "active",
                "next_run_at": "2025-01-01T01:00:00Z",
                "last_scheduled_at": None,
                "last_job_id": None,
                "created_at": "2025-01-01T00:00:00Z",
                "updated_at": "2025-01-01T00:00:00Z",
                "deleted_at": None,
            },
        )

    with FeatureStoreClient(
        "http://feature-store", transport=httpx.MockTransport(handler)
    ) as client:
        result = client.create_schedule(
            "account_backfill",
            "0 * * * *",
            BackfillScheduleDefinition(feature_view="account_stats@1.0.0", window_seconds=3600),
        )
    assert captured["path"] == "/v1/schedules"
    assert result.definition.kind == "backfill"


def test_sdk_parses_async_historical_job() -> None:
    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(
            202,
            json={
                "id": "job-1",
                "kind": "historical_query",
                "status": "pending",
                "payload": {
                    "observation_count": 10001,
                    "resolved_features": ["account_stats@1.0.0:amount"],
                },
                "checkpoints": [],
                "error": None,
                "failure_kind": None,
                "attempt_count": 0,
                "max_attempts": 3,
                "next_attempt_at": None,
                "worker_id": None,
                "lease_expires_at": None,
                "last_heartbeat_at": None,
                "created_at": datetime(2025, 1, 1, tzinfo=UTC).isoformat(),
                "started_at": None,
                "finished_at": None,
                "artifact_expires_at": None,
                "artifacts_cleaned_at": None,
                "result": None,
            },
        )

    with FeatureStoreClient(
        "http://feature-store", transport=httpx.MockTransport(handler)
    ) as client:
        result = client.get_historical_features(
            [
                {
                    "entity_values": {"account_id": "a"},
                    "event_timestamp": "2025-01-01T00:00:00Z",
                }
            ],
            features=["account_stats@1.0.0:amount"],
        )
    assert result.kind == "historical_query"
    assert result.id == "job-1"


def test_sdk_parses_backfill_data_quality_summary() -> None:
    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "id": "job-1",
                "kind": "backfill",
                "status": "succeeded",
                "payload": {},
                "checkpoints": [],
                "error": None,
                "failure_kind": None,
                "attempt_count": 1,
                "max_attempts": 3,
                "next_attempt_at": None,
                "worker_id": None,
                "lease_expires_at": None,
                "last_heartbeat_at": None,
                "created_at": datetime(2025, 1, 1, tzinfo=UTC).isoformat(),
                "started_at": None,
                "finished_at": datetime(2025, 1, 1, tzinfo=UTC).isoformat(),
                "result": {
                    "policy": "quarantine",
                    "evaluated_rows": 2,
                    "valid_rows": 1,
                    "invalid_rows": 1,
                    "quarantined_rows": 1,
                    "counts_by_constraint": {"minimum": 1},
                },
            },
        )

    with FeatureStoreClient(
        "http://feature-store", transport=httpx.MockTransport(handler)
    ) as client:
        result = client.job("job-1")
    assert isinstance(result.result, DataQualitySummary)
    assert result.result.counts_by_constraint == {"minimum": 1}


def test_sdk_streams_job_result_to_file(tmp_path: Path) -> None:
    content = b"parquet-content"

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v1/jobs/job-1/result"
        return httpx.Response(200, content=content)

    output = tmp_path / "result.parquet"
    with FeatureStoreClient(
        "http://feature-store", transport=httpx.MockTransport(handler)
    ) as client:
        returned = client.download_job_result("job-1", output, chunk_size=3)
    assert returned == output
    assert output.read_bytes() == content


def test_sdk_iterates_typed_job_pages_and_forwards_repeated_filters() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        cursor = request.url.params.get("cursor")
        if cursor is None:
            return httpx.Response(
                200, json={"items": [_job_response("job-2")], "next_cursor": "next"}
            )
        return httpx.Response(200, json={"items": [_job_response("job-1")], "next_cursor": None})

    with FeatureStoreClient(
        "http://feature-store", transport=httpx.MockTransport(handler)
    ) as client:
        jobs = list(client.iter_jobs(status=["pending", "retrying"], kind=["backfill"], limit=1))
    assert [job.id for job in jobs] == ["job-2", "job-1"]
    assert requests[0].url.params.get_list("status") == ["pending", "retrying"]
    assert requests[1].url.params["cursor"] == "next"


def test_sdk_parses_history_pages_and_optional_cancellation_reason() -> None:
    calls: list[tuple[str, bytes]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.url.path, request.content))
        if request.url.path.endswith("/attempts"):
            return httpx.Response(
                200,
                json={
                    "items": [
                        {
                            "id": "attempt-1",
                            "job_id": "job-1",
                            "execution_number": 1,
                            "attempt_number": 1,
                            "outcome": "succeeded",
                            "worker_id": "worker",
                            "started_at": "2025-01-01T00:00:00Z",
                            "finished_at": "2025-01-01T00:01:00Z",
                            "failure_kind": None,
                            "error": None,
                        }
                    ],
                    "next_cursor": None,
                },
            )
        if request.url.path.endswith("/partitions"):
            return httpx.Response(200, json={"items": [], "next_cursor": None})
        return httpx.Response(200, json=_job_response("job-1", status="cancelled"))

    with FeatureStoreClient(
        "http://feature-store", transport=httpx.MockTransport(handler)
    ) as client:
        assert client.job_attempts("job-1").items[0].attempt_number == 1
        assert client.job_partitions("job-1").items == []
        client.cancel_job("job-1")
        client.cancel_job("job-1", reason="maintenance")
    assert calls[-2] == ("/v1/jobs/job-1:cancel", b"")
    assert json.loads(calls[-1][1]) == {"reason": "maintenance"}


def test_sdk_incremental_materialization_contract() -> None:
    captured: dict[str, object] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["path"] = request.url.path
        captured["body"] = json.loads(request.content)
        return httpx.Response(202, json={"id": "job-1"})

    with FeatureStoreClient(
        "http://feature-store", transport=httpx.MockTransport(handler)
    ) as client:
        result = client.materialize_incremental(
            "account_stats@1.0.0",
            end=datetime(2025, 1, 2, tzinfo=UTC),
            lookback_seconds=120,
        )
    assert result == {"id": "job-1"}
    assert captured == {
        "path": "/v1/jobs/materializations:incremental",
        "body": {
            "feature_view": "account_stats@1.0.0",
            "end": "2025-01-02T00:00:00Z",
            "lookback_seconds": 120,
        },
    }


def test_sdk_registry_plan_methods_parse_typed_responses(
    tmp_path: Path, manifest: RegistryManifest
) -> None:
    paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        return httpx.Response(
            200,
            json={
                "fingerprint": manifest.fingerprint(),
                "summary": {"created": 0, "unchanged": 0, "rejected": 0},
                "objects": [],
            },
        )

    path = tmp_path / "registry.yaml"
    path.write_text("entities: []\n")
    with FeatureStoreClient(
        "http://feature-store", transport=httpx.MockTransport(handler)
    ) as client:
        assert client.validate(manifest).summary.rejected == 0
        assert client.validate_file(path).objects == []
        assert client.plan(manifest).summary.created == 0
        assert client.plan_file(path).objects == []
    assert paths == [
        "/v1/registry/validate",
        "/v1/registry/validate",
        "/v1/registry/plan",
        "/v1/registry/plan",
    ]


def test_sdk_registry_lifecycle_methods_use_typed_contracts() -> None:
    calls: list[tuple[str, str, object]] = []
    target = RegistryTarget(kind="entity", name="account")
    descriptor = {
        "target": target.model_dump(mode="json"),
        "fingerprint": "abc",
        "spec": {"name": "account", "join_keys": {"account_id": "string"}},
        "provenance": {
            "created_at": "2025-01-01T00:00:00Z",
            "manifest_fingerprint": "abc",
        },
        "metadata": {"owners": [], "tags": {}, "documentation_links": []},
        "deprecation": {
            "status": "active",
            "deprecated_at": None,
            "message": None,
            "replacement": None,
        },
        "updated_at": None,
    }

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content) if request.content else None
        calls.append((request.method, request.url.path, body))
        return httpx.Response(200, json=descriptor)

    with FeatureStoreClient(
        "http://feature-store", transport=httpx.MockTransport(handler)
    ) as client:
        assert client.describe_registry_object(target).target == target
        client.patch_registry_metadata(target, RegistryMetadataPatch(owners=["fraud-team"]))
        client.deprecate_registry_object(target, message="retiring")
        client.activate_registry_object(target)

    assert [(method, path) for method, path, _ in calls] == [
        ("GET", "/v1/registry/object"),
        ("PATCH", "/v1/registry/object/metadata"),
        ("POST", "/v1/registry/object:deprecate"),
        ("POST", "/v1/registry/object:activate"),
    ]
    assert calls[1][2] == {
        "target": {"kind": "entity", "name": "account", "version": None, "feature": None},
        "patch": {
            "owners": ["fraud-team"],
            "tags": None,
            "documentation_links": None,
        },
    }
