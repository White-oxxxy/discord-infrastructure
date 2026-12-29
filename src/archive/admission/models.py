from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from src.archive.release.models import ObjectRef, ReleaseState, Revision, Source


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Account:
    id: int
    kind: str


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class WorkflowRun:
    repository_id: int
    workflow_id: int
    run_id: int
    attempt: int
    event: str
    ref: str
    commit_sha: str
    actor: Account


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ReviewRequest:
    policy_version: str
    run: WorkflowRun
    environment_id: int
    source: Source
    revision: Revision
    state_digest: str
    operation_id: UUID
    binding: ObjectRef
    plan: ObjectRef
    prepared_at: datetime
    expires_at: datetime


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class EnvironmentReview:
    environment_id: int
    reviewer: Account
    state: str


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ReviewEvidence:
    run: WorkflowRun
    request_digest: str
    complete: bool
    reviews: tuple[EnvironmentReview, ...]


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ReleaseDecision:
    request: ReviewRequest
    review: EnvironmentReview
    checked_at: datetime
    pending: ReleaseState
    submitted: ReleaseState
    approved: ReleaseState
