from dataclasses import dataclass, field
from typing import Literal

from src.kafka.admin.settings import AdminConfig


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Profile:
    retention_ms: int
    segment_ms: int
    cleanup_policy: Literal["delete"]
    segment_bytes: int | None = None


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class TaskiqRoute:
    group_id: str
    profile: str
    topics: tuple[str, ...]


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Catalog:
    contracts_sha256: str
    topics: dict[str, str]
    taskiq: dict[str, TaskiqRoute]
    vector: dict[str, str]


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Environment:
    cluster_id: str
    partitions: int
    replication_factor: int
    min_insync_replicas: int
    admin: AdminConfig
    partition_overrides: dict[str, int] = field(default_factory=dict)


type Scope = Literal["guild", "taskiq", "vector"]
