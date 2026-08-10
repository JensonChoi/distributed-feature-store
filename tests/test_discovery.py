from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta

from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from feature_store.api import app, get_session
from feature_store.db import MaterializationState
from feature_store.discovery import DiscoveryService
from feature_store.jobs import JobService
from feature_store.models import (
    Feature,
    FeatureView,
    JobKind,
    JobRequest,
    RegistryManifest,
    RegistryMetadataPatch,
    RegistryTarget,
    ValueType,
)
from feature_store.registry import Registry


def test_discovery_snapshot_combines_catalog_lineage_freshness_and_jobs(
    session: Session, manifest: RegistryManifest
) -> None:
    registry = Registry(session)
    registry.apply(manifest)
    registry.apply(
        RegistryManifest(
            feature_views=[
                FeatureView(
                    name="account_stats",
                    version="2.0.0",
                    entity="account",
                    features=[
                        Feature(
                            name="amount",
                            dtype=ValueType.FLOAT64,
                            description="Latest account amount",
                        ),
                        Feature(name="count", dtype=ValueType.INT64),
                    ],
                    batch_source="transactions",
                    stream_source="account_stream",
                    batch_sql=(
                        "SELECT account_id, event_timestamp, event_id, amount, count FROM source"
                    ),
                    description="Account behavior aggregates",
                )
            ]
        )
    )
    registry.patch_metadata(
        RegistryTarget(kind="feature_view", name="account_stats", version="2.0.0"),
        RegistryMetadataPatch(owners=["fraud-platform"], tags={"tier": "critical"}),
    )
    registry.deprecate(
        RegistryTarget(kind="feature_view", name="account_stats", version="1.0.0"),
        message="use v2",
    )
    now = datetime(2025, 1, 3, tzinfo=UTC)
    session.add(
        MaterializationState(
            feature_view="account_stats@2.0.0",
            watermark=now - timedelta(hours=2),
            source_freshness_at=now - timedelta(minutes=15),
            last_successful_job_id="successful-job",
            updated_at=now,
        )
    )
    JobService(session).create(
        JobKind.BACKFILL,
        JobRequest(
            feature_view="account_stats@2.0.0",
            start=now - timedelta(days=1),
            end=now,
        ),
    )

    snapshot = DiscoveryService(session, now=now).snapshot()
    assert snapshot.summary.model_dump() == {
        "entities": 1,
        "sources": 2,
        "feature_views": 1,
        "feature_versions": 2,
        "features": 3,
        "feature_services": 1,
        "active_jobs": 1,
        "deprecated_objects": 1,
    }
    view = next(item for item in snapshot.objects if item.ref == "feature_view:account_stats@2.0.0")
    assert view.owners == ["fraud-platform"]
    assert view.tags == {"tier": "critical"}
    assert view.description == "Account behavior aggregates"
    assert {
        (edge.source, edge.target, edge.relationship) for edge in snapshot.lineage
    } >= {
        ("entity:account", "feature_view:account_stats@2.0.0", "entity"),
        ("batch_source:transactions", "feature_view:account_stats@2.0.0", "batch input"),
        ("stream_source:account_stream", "feature_view:account_stats@2.0.0", "stream input"),
        ("feature_view:account_stats@1.0.0", "feature_service:fraud_v1", "serves"),
    }
    freshness = next(
        item for item in snapshot.freshness if item.feature_view == "account_stats@2.0.0"
    )
    assert freshness.watermark_age_seconds == 7200
    assert freshness.source_age_seconds == 900
    assert freshness.last_successful_job_id == "successful-job"
    assert snapshot.recent_jobs[0].feature_views == ["account_stats@2.0.0"]


def test_discovery_api_and_ui_are_read_only_and_self_contained(
    session: Session, manifest: RegistryManifest
) -> None:
    Registry(session).apply(manifest)

    def override_session() -> Iterator[Session]:
        yield session

    app.dependency_overrides[get_session] = override_session
    client = TestClient(app)
    try:
        response = client.get("/v1/discovery")
        assert response.status_code == 200
        assert response.json()["summary"]["feature_versions"] == 1
        assert response.json()["generated_at"].endswith("Z")

        page = client.get("/ui")
        assert page.status_code == 200
        assert "Atlas — Feature Discovery" in page.text
        assert "READ ONLY" in page.text
        assert client.get("/ui/assets/styles.css").status_code == 200
        script = client.get("/ui/assets/app.js")
        assert script.status_code == 200
        assert 'fetch("/v1/discovery"' in script.text
        assert client.post("/v1/discovery").status_code == 405
    finally:
        client.close()
        app.dependency_overrides.clear()


def test_empty_discovery_snapshot_has_stable_sections(session: Session) -> None:
    snapshot = DiscoveryService(session, now=datetime(2025, 1, 1, tzinfo=UTC)).snapshot()
    assert snapshot.summary.feature_versions == 0
    assert snapshot.objects == []
    assert snapshot.lineage == []
    assert snapshot.freshness == []
    assert snapshot.recent_jobs == []
