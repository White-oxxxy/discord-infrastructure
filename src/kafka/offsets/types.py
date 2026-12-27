from dataclasses import dataclass
from enum import StrEnum


class PositionStatus(StrEnum):
    CURRENT = "current"
    LAGGING = "lagging"
    MISSING = "missing"
    EXPIRED = "expired"
    AHEAD = "ahead"


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class PartitionPosition:
    partition: int
    earliest: int
    latest: int
    committed: int | None
    lag: int | None
    status: PositionStatus


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class GroupSnapshot:
    cluster_id: str
    topic_id: str
    topic: str
    group: str
    inactive: bool
    partitions: tuple[PartitionPosition, ...]


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class GroupInitializationPlan:
    current: tuple[GroupSnapshot, ...]
    target: int
    blocked: list[str]
    digest: str


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class RecoveryPlan:
    current: GroupSnapshot
    partition: int
    target: int
    blocked: list[str]
    digest: str
