from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from uuid import UUID


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Source:
    environment: str
    name: str


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Revision:
    number: int
    change_id: UUID


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ObjectRef:
    key: str
    version_id: str
    sha256: str


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Reservation:
    source: Source
    revision: Revision
    archive_id: UUID
    release: str


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Binding:
    reservation: ObjectRef
    allocation: Reservation
    guild_binding: str


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Plan:
    source: Source
    binding: ObjectRef
    operation_id: UUID
    prepared_by: str
    guild_plan: str


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Result:
    source: Source
    revision: Revision
    operation_id: UUID
    plan: ObjectRef
    checkpoint: ObjectRef
    heads: ObjectRef
    blocks: ObjectRef


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class LegacyLocation:
    endpoint: str
    owner: str
    bucket: str
    checkpoint_bucket: str


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ActiveRelease:
    release: str
    evidence: ObjectRef
    operation_id: UUID | None
    legacy_location: LegacyLocation | None = None


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Approval:
    operator: str
    approved_at: datetime
    plan: ObjectRef


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Candidate:
    allocation: Reservation
    reservation: ObjectRef
    binding: ObjectRef
    expires_at: datetime


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Submission:
    operation_id: UUID
    plan: ObjectRef
    prepared_by: str


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ReleaseState:
    source: Source
    revision: Revision
    active: ActiveRelease | None
    candidate: Candidate | None
    submission: Submission | None
    approval: Approval | None


class WriteOutcome(StrEnum):
    APPLIED = "applied"
    UNCHANGED = "unchanged"
    CONFLICT = "conflict"


type Document = Reservation | Binding | Plan | Result | ReleaseState
