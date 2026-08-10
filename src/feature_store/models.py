from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime
from enum import StrEnum
from typing import Annotated, Any, Literal
from urllib.parse import urlparse

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

NAME_PATTERN = re.compile(r"^[a-z][a-z0-9_]{1,62}$")
VERSION_PATTERN = re.compile(r"^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)$")
FEATURE_REF_PATTERN = re.compile(
    r"^(?P<view>[a-z][a-z0-9_]{1,62})@(?P<version>\d+\.\d+\.\d+):(?P<feature>[a-z][a-z0-9_]{1,62})$"
)


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ValueType(StrEnum):
    STRING = "string"
    INT64 = "int64"
    FLOAT64 = "float64"
    BOOL = "bool"
    TIMESTAMP = "timestamp"


class QualityPolicy(StrEnum):
    REJECT = "reject"
    QUARANTINE = "quarantine"
    REPORT = "report"


class QualityConstraintType(StrEnum):
    NULLABLE = "nullable"
    MINIMUM = "minimum"
    MAXIMUM = "maximum"
    ACCEPTED_VALUES = "accepted_values"
    UNIQUE = "unique"
    MAX_AGE_SECONDS = "max_age_seconds"


class FeatureQuality(StrictModel):
    nullable: bool = True
    minimum: int | float | None = None
    maximum: int | float | None = None
    accepted_values: list[Any] | None = None
    unique: bool = False
    max_age_seconds: int | None = Field(default=None, ge=0)

    @field_validator("minimum", "maximum", mode="before")
    @classmethod
    def bounds_are_numeric(cls, value: Any) -> Any:
        if value is not None and (isinstance(value, bool) or not isinstance(value, (int, float))):
            raise ValueError("quality bounds must be numeric")
        return value

    @field_validator("max_age_seconds", mode="before")
    @classmethod
    def age_is_integer(cls, value: Any) -> Any:
        if value is not None and (isinstance(value, bool) or not isinstance(value, int)):
            raise ValueError("max_age_seconds must be an integer")
        return value

    @model_validator(mode="after")
    def valid_range(self) -> FeatureQuality:
        if self.minimum is not None and self.maximum is not None and self.minimum > self.maximum:
            raise ValueError("quality minimum cannot exceed maximum")
        if self.accepted_values is not None:
            if not self.accepted_values:
                raise ValueError("accepted_values must not be empty")
            canonical = [
                json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)
                for value in self.accepted_values
            ]
            if len(canonical) != len(set(canonical)):
                raise ValueError("accepted_values must be unique")
        return self


class Entity(StrictModel):
    name: str
    join_keys: dict[str, ValueType]

    @model_validator(mode="after")
    def validate_entity(self) -> Entity:
        if not NAME_PATTERN.fullmatch(self.name):
            raise ValueError("entity name must be lowercase snake_case")
        if not self.join_keys:
            raise ValueError("entity requires at least one join key")
        for key in self.join_keys:
            if not NAME_PATTERN.fullmatch(key):
                raise ValueError(f"invalid join key: {key}")
        return self


class BatchSource(StrictModel):
    name: str
    uri: str
    event_timestamp_field: str = "event_timestamp"

    @field_validator("name", "event_timestamp_field")
    @classmethod
    def valid_names(cls, value: str) -> str:
        if not NAME_PATTERN.fullmatch(value):
            raise ValueError("names must be lowercase snake_case")
        return value


class StreamSource(StrictModel):
    name: str
    topic: str
    dead_letter_topic: str | None = None

    @field_validator("name")
    @classmethod
    def valid_name(cls, value: str) -> str:
        if not NAME_PATTERN.fullmatch(value):
            raise ValueError("name must be lowercase snake_case")
        return value


class Feature(StrictModel):
    name: str
    dtype: ValueType
    description: str = ""
    quality: FeatureQuality | None = None

    @field_validator("name")
    @classmethod
    def valid_name(cls, value: str) -> str:
        if not NAME_PATTERN.fullmatch(value):
            raise ValueError("feature name must be lowercase snake_case")
        return value

    @model_validator(mode="after")
    def validate_quality(self) -> Feature:
        quality = self.quality
        if quality is None:
            return self
        if (quality.minimum is not None or quality.maximum is not None) and self.dtype not in {
            ValueType.INT64,
            ValueType.FLOAT64,
        }:
            raise ValueError("minimum and maximum require an int64 or float64 feature")
        if self.dtype == ValueType.INT64:
            for bound in (quality.minimum, quality.maximum):
                if bound is not None and (not isinstance(bound, int) or isinstance(bound, bool)):
                    raise ValueError("int64 bounds must be integers")
        if quality.accepted_values is not None:
            if self.dtype == ValueType.TIMESTAMP:
                raise ValueError(
                    "accepted_values are only supported for scalar categorical features"
                )
            for value in quality.accepted_values:
                if value is None:
                    raise ValueError("accepted_values cannot contain null")
                try:
                    validate_feature_value(self.dtype, value)
                except ValueError as exc:
                    raise ValueError("accepted_values must match the feature dtype") from exc
            if self.dtype == ValueType.FLOAT64:
                numeric = [float(value) for value in quality.accepted_values]
                if len(numeric) != len(set(numeric)):
                    raise ValueError("accepted_values must be unique")
        return self

    def registry_spec(self) -> dict[str, Any]:
        spec = self.model_dump(mode="json")
        if self.quality is None:
            spec.pop("quality", None)
        return spec


class FeatureView(StrictModel):
    name: str
    version: str
    entity: str
    features: list[Feature]
    batch_source: str
    batch_sql: str
    stream_source: str | None = None
    ttl_seconds: int | None = Field(default=None, gt=0)
    description: str = ""
    quality_policy: QualityPolicy | None = None

    @model_validator(mode="after")
    def validate_view(self) -> FeatureView:
        if not NAME_PATTERN.fullmatch(self.name):
            raise ValueError("feature view name must be lowercase snake_case")
        if not VERSION_PATTERN.fullmatch(self.version):
            raise ValueError("version must be semantic major.minor.patch")
        if not self.features:
            raise ValueError("feature view requires at least one feature")
        names = [feature.name for feature in self.features]
        if len(names) != len(set(names)):
            raise ValueError("feature names must be unique")
        if not self.batch_sql.strip().lower().startswith(("select", "with")):
            raise ValueError("batch_sql must be a SELECT query")
        return self

    @property
    def ref(self) -> str:
        return f"{self.name}@{self.version}"

    @property
    def effective_quality_policy(self) -> QualityPolicy:
        return self.quality_policy or QualityPolicy.REJECT

    def registry_spec(self) -> dict[str, Any]:
        spec = self.model_dump(mode="json")
        if self.quality_policy is None:
            spec.pop("quality_policy", None)
        spec["features"] = [feature.registry_spec() for feature in self.features]
        return spec


class FeatureService(StrictModel):
    name: str
    features: list[str]
    description: str = ""

    @model_validator(mode="after")
    def validate_refs(self) -> FeatureService:
        if not NAME_PATTERN.fullmatch(self.name):
            raise ValueError("feature service name must be lowercase snake_case")
        if not self.features:
            raise ValueError("feature service requires at least one feature")
        invalid = [ref for ref in self.features if not FEATURE_REF_PATTERN.fullmatch(ref)]
        if invalid:
            raise ValueError(f"feature references must be view@x.y.z:feature: {invalid}")
        return self


class RegistryManifest(StrictModel):
    entities: list[Entity] = []
    batch_sources: list[BatchSource] = []
    stream_sources: list[StreamSource] = []
    feature_views: list[FeatureView] = []
    feature_services: list[FeatureService] = []

    def fingerprint(self) -> str:
        spec = self.model_dump(mode="json")
        spec["feature_views"] = [view.registry_spec() for view in self.feature_views]
        payload = json.dumps(spec, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(payload.encode()).hexdigest()


class Observation(StrictModel):
    entity_values: dict[str, Any]
    event_timestamp: datetime

    @model_validator(mode="after")
    def timezone_required(self) -> Observation:
        if self.event_timestamp.tzinfo is None:
            raise ValueError("event_timestamp must include a timezone")
        return self


class HistoricalQuery(StrictModel):
    observations: list[Observation]
    features: list[str] = []
    feature_service: str | None = None

    @model_validator(mode="after")
    def one_selector(self) -> HistoricalQuery:
        if bool(self.features) == bool(self.feature_service):
            raise ValueError("provide exactly one of features or feature_service")
        return self


class OnlineQuery(StrictModel):
    entities: list[dict[str, Any]]
    features: list[str] = []
    feature_service: str | None = None

    @model_validator(mode="after")
    def one_selector(self) -> OnlineQuery:
        if bool(self.features) == bool(self.feature_service):
            raise ValueError("provide exactly one of features or feature_service")
        return self


class JobKind(StrEnum):
    BACKFILL = "backfill"
    MATERIALIZE = "materialize"
    OFFLINE_APPEND = "offline_append"
    HISTORICAL_QUERY = "historical_query"


class JobStatus(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    RETRYING = "retrying"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    EXHAUSTED = "exhausted"
    CANCELLED = "cancelled"


class JobFailureKind(StrEnum):
    RETRYABLE = "retryable"
    TERMINAL = "terminal"
    LEASE_EXPIRED = "lease_expired"


class JobProgress(StrictModel):
    phase: str = "queued"
    completed_units: int = Field(default=0, ge=0)
    total_units: int = Field(default=1, ge=0)
    percentage: float = Field(default=0.0, ge=0, le=100)
    current_partition: str | None = None
    updated_at: datetime | None = None


class JobLinks(StrictModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    self_url: str = Field(alias="self")
    attempts: str
    partitions: str
    result: str | None = Field(default=None, exclude_if=lambda value: value is None)
    logs: str | None = Field(default=None, exclude_if=lambda value: value is None)
    metrics: str | None = Field(default=None, exclude_if=lambda value: value is None)


class JobCancellationRequest(StrictModel):
    reason: str | None = Field(default=None, max_length=1000)


class JobAttemptResponse(StrictModel):
    id: str
    job_id: str
    execution_number: int
    attempt_number: int
    outcome: str
    worker_id: str
    started_at: datetime
    finished_at: datetime | None
    failure_kind: JobFailureKind | None
    error: str | None


class JobPartitionResponse(StrictModel):
    id: str
    job_id: str
    attempt_id: str
    partition_start: datetime
    partition_end: datetime
    status: str
    started_at: datetime
    finished_at: datetime | None
    row_count: int | None
    error: str | None


class JobRequest(StrictModel):
    feature_view: str
    start: datetime
    end: datetime

    @model_validator(mode="after")
    def valid_range(self) -> JobRequest:
        if self.start.tzinfo is None or self.end.tzinfo is None:
            raise ValueError("job timestamps must include a timezone")
        if self.start >= self.end:
            raise ValueError("start must be before end")
        return self


class IncrementalMaterializationRequest(StrictModel):
    feature_view: str
    end: datetime | None = None
    lookback_seconds: int | None = Field(default=None, ge=0)

    @field_validator("end")
    @classmethod
    def timezone_required(cls, value: datetime | None) -> datetime | None:
        if value is not None and value.tzinfo is None:
            raise ValueError("end must include a timezone")
        return value


class ScheduleKind(StrEnum):
    BACKFILL = "backfill"
    MATERIALIZATION = "materialization"


class ScheduleState(StrEnum):
    ACTIVE = "active"
    PAUSED = "paused"
    DELETED = "deleted"


class BackfillScheduleDefinition(StrictModel):
    kind: Literal[ScheduleKind.BACKFILL] = ScheduleKind.BACKFILL
    feature_view: str
    window_seconds: int = Field(gt=0, le=31_536_000)


class MaterializationScheduleDefinition(StrictModel):
    kind: Literal[ScheduleKind.MATERIALIZATION] = ScheduleKind.MATERIALIZATION
    feature_view: str
    lookback_seconds: int | None = Field(default=None, ge=0, le=2_592_000)


ScheduleDefinition = Annotated[
    BackfillScheduleDefinition | MaterializationScheduleDefinition,
    Field(discriminator="kind"),
]


class ScheduleCreate(StrictModel):
    name: str
    cron: str
    definition: ScheduleDefinition

    @field_validator("name")
    @classmethod
    def valid_name(cls, value: str) -> str:
        if not NAME_PATTERN.fullmatch(value):
            raise ValueError("schedule name must be lowercase snake_case")
        return value


class SchedulePatch(StrictModel):
    cron: str | None = None
    window_seconds: int | None = Field(default=None, gt=0, le=31_536_000)
    lookback_seconds: int | None = Field(default=None, ge=0, le=2_592_000)

    @model_validator(mode="after")
    def not_empty(self) -> SchedulePatch:
        if not self.model_fields_set:
            raise ValueError("schedule patch must set at least one field")
        if "cron" in self.model_fields_set and self.cron is None:
            raise ValueError("cron cannot be null")
        if "window_seconds" in self.model_fields_set and self.window_seconds is None:
            raise ValueError("window_seconds cannot be null")
        return self


class ScheduleResponse(StrictModel):
    id: str
    name: str
    cron: str
    timezone: Literal["UTC"] = "UTC"
    definition: ScheduleDefinition
    state: ScheduleState
    next_run_at: datetime | None
    last_scheduled_at: datetime | None
    last_job_id: str | None
    created_at: datetime
    updated_at: datetime
    deleted_at: datetime | None = None


class StreamFeatureEvent(StrictModel):
    event_id: str = Field(min_length=1, max_length=256)
    feature_view: str
    entity_values: dict[str, Any]
    event_timestamp: datetime
    values: dict[str, Any]

    @model_validator(mode="after")
    def timezone_required(self) -> StreamFeatureEvent:
        if self.event_timestamp.tzinfo is None:
            raise ValueError("event_timestamp must include a timezone")
        return self


class StreamEventState(StrEnum):
    PENDING = "pending"
    STAGED = "staged"
    APPLIED = "applied"


def validate_feature_value(dtype: ValueType, value: Any) -> None:
    """Validate a stream value without coercing producer data."""
    if value is None:
        return
    valid = False
    if dtype == ValueType.STRING:
        valid = isinstance(value, str)
    elif dtype == ValueType.INT64:
        valid = isinstance(value, int) and not isinstance(value, bool) and -(2**63) <= value < 2**63
    elif dtype == ValueType.FLOAT64:
        valid = isinstance(value, (int, float)) and not isinstance(value, bool)
    elif dtype == ValueType.BOOL:
        valid = isinstance(value, bool)
    elif dtype == ValueType.TIMESTAMP:
        try:
            parsed = value if isinstance(value, datetime) else datetime.fromisoformat(value)
            valid = parsed.tzinfo is not None
        except (TypeError, ValueError):
            valid = False
    if not valid:
        raise ValueError(f"value {value!r} does not match {dtype}")


class RegistryObjectStatus(StrEnum):
    CREATED = "created"
    UNCHANGED = "unchanged"
    REJECTED = "rejected"


class RegistryObjectKind(StrEnum):
    ENTITY = "entity"
    BATCH_SOURCE = "batch_source"
    STREAM_SOURCE = "stream_source"
    FEATURE_VIEW = "feature_view"
    FEATURE_SERVICE = "feature_service"


class RegistryLifecycleStatus(StrEnum):
    ACTIVE = "active"
    DEPRECATED = "deprecated"


class RegistryTarget(StrictModel):
    kind: RegistryObjectKind
    name: str
    version: str | None = None
    feature: str | None = None

    @model_validator(mode="after")
    def validate_target(self) -> RegistryTarget:
        if not NAME_PATTERN.fullmatch(self.name):
            raise ValueError("registry target name must be lowercase snake_case")
        if self.kind == RegistryObjectKind.FEATURE_VIEW:
            if self.version is None or not VERSION_PATTERN.fullmatch(self.version):
                raise ValueError("feature view targets require a semantic version")
        elif self.version is not None:
            raise ValueError("only feature view targets accept a version")
        if self.feature is not None:
            if self.kind != RegistryObjectKind.FEATURE_VIEW:
                raise ValueError("only feature view targets accept a feature")
            if not NAME_PATTERN.fullmatch(self.feature):
                raise ValueError("feature target name must be lowercase snake_case")
        return self

    @property
    def ref(self) -> str:
        suffix = f"@{self.version}" if self.version else ""
        feature = f":{self.feature}" if self.feature else ""
        return f"{self.kind}:{self.name}{suffix}{feature}"


def _validate_metadata_values(
    owners: list[str] | None,
    tags: dict[str, str] | None,
    documentation_links: list[str] | None,
) -> tuple[list[str] | None, dict[str, str] | None, list[str] | None]:
    if owners is not None:
        if len(owners) > 100 or any(not owner.strip() or len(owner) > 256 for owner in owners):
            raise ValueError("owners must contain 100 or fewer non-empty strings")
        if len(owners) != len(set(owners)):
            raise ValueError("owners must be unique")
    if tags is not None and (
        len(tags) > 100
        or any(not key.strip() or len(key) > 128 or len(value) > 512 for key, value in tags.items())
    ):
        raise ValueError("tags must contain 100 or fewer bounded string pairs")
    if documentation_links is not None:
        if len(documentation_links) > 100 or len(documentation_links) != len(
            set(documentation_links)
        ):
            raise ValueError("documentation links must be unique and contain at most 100 URLs")
        for link in documentation_links:
            parsed = urlparse(link)
            if parsed.scheme not in {"http", "https"} or not parsed.netloc or len(link) > 2048:
                raise ValueError("documentation links must be HTTP(S) URLs")
    return owners, tags, documentation_links


class RegistryMetadata(StrictModel):
    owners: list[str] = []
    tags: dict[str, str] = {}
    documentation_links: list[str] = []

    @model_validator(mode="after")
    def validate_metadata(self) -> RegistryMetadata:
        _validate_metadata_values(self.owners, self.tags, self.documentation_links)
        return self


class RegistryMetadataPatch(StrictModel):
    owners: list[str] | None = None
    tags: dict[str, str] | None = None
    documentation_links: list[str] | None = None

    @model_validator(mode="after")
    def validate_patch(self) -> RegistryMetadataPatch:
        if not self.model_fields_set:
            raise ValueError("metadata patch must set at least one field")
        _validate_metadata_values(self.owners, self.tags, self.documentation_links)
        return self


class RegistryProvenance(StrictModel):
    created_at: datetime
    manifest_fingerprint: str


class RegistryDeprecation(StrictModel):
    status: RegistryLifecycleStatus = RegistryLifecycleStatus.ACTIVE
    deprecated_at: datetime | None = None
    message: str | None = None
    replacement: RegistryTarget | None = None


class RegistryDescriptor(StrictModel):
    target: RegistryTarget
    fingerprint: str
    spec: dict[str, Any]
    provenance: RegistryProvenance
    metadata: RegistryMetadata = RegistryMetadata()
    deprecation: RegistryDeprecation = RegistryDeprecation()
    updated_at: datetime | None = None


class RegistryWarning(StrictModel):
    code: Literal["deprecated_registry_target"] = "deprecated_registry_target"
    target: RegistryTarget
    message: str
    deprecated_at: datetime
    replacement: RegistryTarget | None = None
    inherited_from: RegistryTarget | None = None


class RegistryMetadataUpdate(StrictModel):
    target: RegistryTarget
    patch: RegistryMetadataPatch

    @model_validator(mode="before")
    @classmethod
    def accept_flat_patch(cls, value: Any) -> Any:
        if isinstance(value, dict) and "patch" not in value:
            patch_fields = {
                key: value[key] for key in ("owners", "tags", "documentation_links") if key in value
            }
            if patch_fields:
                return {"target": value.get("target"), "patch": patch_fields}
        return value


class RegistryDeprecationRequest(StrictModel):
    target: RegistryTarget
    message: str | None = Field(default=None, max_length=2000)
    replacement: RegistryTarget | None = None

    @model_validator(mode="before")
    @classmethod
    def accept_flat_target(cls, value: Any) -> Any:
        if isinstance(value, dict) and "target" not in value:
            target = {
                key: value[key] for key in ("kind", "name", "version", "feature") if key in value
            }
            return {
                "target": target,
                "message": value.get("message"),
                "replacement": value.get("replacement"),
            }
        return value


class RegistryActivationRequest(StrictModel):
    target: RegistryTarget

    @model_validator(mode="before")
    @classmethod
    def accept_flat_target(cls, value: Any) -> Any:
        if isinstance(value, dict) and "target" not in value:
            return {
                "target": {
                    key: value[key]
                    for key in ("kind", "name", "version", "feature")
                    if key in value
                }
            }
        return value


class ApplyResult(StrictModel):
    fingerprint: str
    created: int
    unchanged: int
    warnings: list[RegistryWarning] = []


class RegistryIssueCode(StrEnum):
    IMMUTABLE_CONFLICT = "immutable_conflict"
    MISSING_ENTITY = "missing_entity"
    MISSING_BATCH_SOURCE = "missing_batch_source"
    MISSING_STREAM_SOURCE = "missing_stream_source"
    MISSING_FEATURE_VIEW = "missing_feature_view"
    MISSING_FEATURE = "missing_feature"


class RegistryDiffOperation(StrEnum):
    ADDED = "added"
    REMOVED = "removed"
    CHANGED = "changed"


class RegistryObjectIdentity(StrictModel):
    kind: RegistryObjectKind
    name: str
    version: str | None = None


class RegistryIssue(StrictModel):
    code: RegistryIssueCode
    path: str
    message: str


class RegistryDifference(StrictModel):
    path: str
    operation: RegistryDiffOperation
    existing: Any = None
    proposed: Any = None


class RegistryObjectPlan(StrictModel):
    identity: RegistryObjectIdentity
    status: RegistryObjectStatus
    issues: list[RegistryIssue] = []
    differences: list[RegistryDifference] = []


class RegistryPlanSummary(StrictModel):
    created: int
    unchanged: int
    rejected: int


class RegistryPlan(StrictModel):
    fingerprint: str
    summary: RegistryPlanSummary
    objects: list[RegistryObjectPlan]
    warnings: list[RegistryWarning] = []


class QueryStatus(StrEnum):
    PRESENT = "present"
    MISSING = "missing"
    EXPIRED = "expired"


class QueryResponse(StrictModel):
    resolved_features: list[str]
    rows: list[dict[str, Any]]
    warnings: list[RegistryWarning] = []


class HistoricalResult(StrictModel):
    format: Literal["parquet"] = "parquet"
    content_type: str = "application/vnd.apache.parquet"
    row_count: int
    byte_size: int
    resolved_features: list[str]
    warnings: list[RegistryWarning] = []
    download_url: str
    expires_at: datetime
    cleaned_up: bool = False


class MaterializationSummary(StrictModel):
    mode: Literal["explicit", "incremental"]
    effective_start: datetime | None
    effective_end: datetime
    lookback_seconds: int
    scanned_rows: int
    candidate_entities: int
    updated_entities: int
    skipped_entities: int
    source_freshness_at: datetime | None
    freshness_lag_seconds: float | None
    resulting_watermark: datetime | None


class DataQualitySummary(StrictModel):
    policy: QualityPolicy
    evaluated_rows: int = Field(ge=0)
    valid_rows: int = Field(ge=0)
    invalid_rows: int = Field(ge=0)
    quarantined_rows: int = Field(ge=0)
    counts_by_constraint: dict[QualityConstraintType, int] = {}


class JobResponse(StrictModel):
    id: str
    kind: JobKind
    status: JobStatus
    feature_views: list[str] = []
    payload: dict[str, Any]
    checkpoints: list[str]
    error: str | None
    failure_kind: JobFailureKind | None
    attempt_count: int
    max_attempts: int
    execution_number: int = 1
    next_attempt_at: datetime | None
    worker_id: str | None
    lease_expires_at: datetime | None
    last_heartbeat_at: datetime | None
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    schedule_id: str | None = None
    scheduled_for: datetime | None = None
    artifact_expires_at: datetime | None = None
    artifacts_cleaned_at: datetime | None = None
    progress: JobProgress = JobProgress()
    cancellation_reason: str | None = None
    cancelled_at: datetime | None = None
    links: JobLinks | None = None
    result: HistoricalResult | MaterializationSummary | DataQualitySummary | None = None


class JobPage(StrictModel):
    items: list[JobResponse]
    next_cursor: str | None


class JobAttemptPage(StrictModel):
    items: list[JobAttemptResponse]
    next_cursor: str | None


class JobPartitionPage(StrictModel):
    items: list[JobPartitionResponse]
    next_cursor: str | None


class DiscoverySummary(StrictModel):
    entities: int
    sources: int
    feature_views: int
    feature_versions: int
    features: int
    feature_services: int
    active_jobs: int
    deprecated_objects: int


class DiscoveryObject(StrictModel):
    ref: str
    kind: RegistryObjectKind
    name: str
    version: str | None
    description: str
    status: RegistryLifecycleStatus
    owners: list[str]
    tags: dict[str, str]
    documentation_links: list[str]
    created_at: datetime
    updated_at: datetime | None
    spec: dict[str, Any]


class DiscoveryLineageEdge(StrictModel):
    source: str
    target: str
    relationship: str


class DiscoveryFreshness(StrictModel):
    feature_view: str
    watermark: datetime | None
    source_freshness_at: datetime | None
    watermark_age_seconds: float | None
    source_age_seconds: float | None
    active_job_id: str | None
    last_successful_job_id: str | None


class DiscoveryResponse(StrictModel):
    generated_at: datetime
    summary: DiscoverySummary
    objects: list[DiscoveryObject]
    lineage: list[DiscoveryLineageEdge]
    freshness: list[DiscoveryFreshness]
    recent_jobs: list[JobResponse]


JsonObject = dict[str, Any]
FeatureSelector = Literal["features", "feature_service"]
