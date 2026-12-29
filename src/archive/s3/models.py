from dataclasses import dataclass

from src.archive.release.models import ObjectRef, ReleaseState


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class StoredObject:
    reference: ObjectRef
    etag: str
    body: bytes


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class StoredState:
    reference: ObjectRef
    etag: str
    state: ReleaseState
