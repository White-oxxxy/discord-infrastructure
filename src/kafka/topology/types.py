from collections.abc import Mapping
from dataclasses import dataclass


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Topic:
    partitions: int
    replicas: int
    config: dict[str, str]


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ObservedTopic:
    topic_id: str
    partitions: int
    replicas: tuple[int, ...]
    config: Mapping[str, str | None]


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Plan:
    create: list[str]
    blocked: list[str]
    digest: str


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ImportPlan:
    cluster_id: str
    additions: dict[str, str]
    observed: dict[str, ObservedTopic]
    missing: list[str]
    drift: list[str]
    blocked: list[str]
    digest: str


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class OffsetRange:
    earliest: int
    latest: int


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ConfigChange:
    current: str
    desired: str


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ConfigPlan:
    cluster_id: str
    topic: str
    topic_id: str
    changes: dict[str, ConfigChange]
    reductions: list[str]
    offsets: dict[int, OffsetRange]
    blocked: list[str]
    digest: str
