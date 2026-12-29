from dataclasses import dataclass

from src.archive.release.models import Source


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class AdmissionSettings:
    policy_version: str
    source: Source
    repository_id: int
    workflow_id: int
    environment_id: int
    ref: str
    commit_sha: str
    preparer_ids: frozenset[int]
    reviewer_ids: frozenset[int]
    max_age_seconds: int
