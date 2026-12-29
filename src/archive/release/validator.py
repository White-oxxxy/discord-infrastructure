import re

from src.archive.exception import InvalidReleaseDocumentError
from src.archive.release.guild import binding_expiration, validate_plan
from src.archive.release.models import (
    Binding,
    Document,
    ObjectRef,
    Plan,
    ReleaseState,
    Reservation,
    Result,
    Revision,
    Source,
)


def require(condition: bool) -> None:
    if not condition:
        raise InvalidReleaseDocumentError("Inconsistent archive release document")


def _name(value: str) -> None:
    require(re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}", value) is not None)


def validate_source(source: Source) -> None:
    _name(source.environment)
    require(source.name == "guild/event-store")


def _revision(revision: Revision) -> None:
    require(
        type(revision.number) is int
        and revision.number >= 1
        and revision.change_id.version == 7
    )


def validate_ref(ref: ObjectRef, key: str | None = None) -> None:
    require(all(part not in ("", ".", "..") for part in ref.key.split("/")))
    require(key is None or ref.key == key)
    require(bool(ref.version_id.strip()) and ref.version_id.strip() != "null")
    require(re.fullmatch("[0-9a-f]{64}", ref.sha256) is not None)


def _reservation(value: Reservation) -> None:
    validate_source(value.source)
    _revision(value.revision)
    _name(value.release)
    require(value.archive_id.int != 0)


def _state(state: ReleaseState) -> None:
    validate_source(state.source)
    _revision(state.revision)
    active = state.active
    candidate = state.candidate
    submission = state.submission
    approval = state.approval

    if active is not None:
        _name(active.release)
        validate_ref(active.evidence)

        location = active.legacy_location

        if active.operation_id is None:
            if location is None:
                raise InvalidReleaseDocumentError("Missing legacy location")

            require(
                all(
                    item.strip()
                    for item in (
                        location.endpoint,
                        location.owner,
                        location.bucket,
                        location.checkpoint_bucket,
                    )
                )
            )

        else:
            require(location is None and active.operation_id.version == 7)
            validate_ref(active.evidence, f"results/{active.operation_id}.json")

    if candidate is None:
        require(submission is None and approval is None)
        return

    allocation = candidate.allocation
    _reservation(allocation)
    require(allocation.source == state.source)
    require(
        active is None
        or (active.operation_id is None and active.release != allocation.release)
    )
    require(candidate.expires_at.utcoffset() is not None)
    validate_ref(candidate.reservation, f"reservations/{allocation.archive_id}.json")
    validate_ref(candidate.binding, f"bindings/{allocation.release}.json")
    steps = 1 + int(submission is not None) + int(approval is not None)
    require(state.revision.number == allocation.revision.number + steps)

    if submission is None:
        require(approval is None)
        return

    require(
        submission.operation_id.version == 7 and bool(submission.prepared_by.strip())
    )
    validate_ref(submission.plan, f"plans/{submission.operation_id}.json")

    if approval is not None:
        require(approval.plan == submission.plan)
        require(
            bool(approval.operator.strip())
            and approval.operator.strip() != submission.prepared_by.strip()
        )
        require(
            approval.approved_at.utcoffset() is not None
            and approval.approved_at < candidate.expires_at
        )


def validate_document(document: Document) -> None:
    try:
        match document:
            case Reservation():
                _reservation(document)

            case Binding():
                _reservation(document.allocation)
                validate_ref(
                    document.reservation,
                    f"reservations/{document.allocation.archive_id}.json",
                )
                binding_expiration(document)

            case Plan():
                validate_source(document.source)
                require(
                    document.operation_id.version == 7
                    and bool(document.prepared_by.strip())
                )
                validate_ref(document.binding)
                validate_plan(document)

            case Result():
                validate_source(document.source)
                _revision(document.revision)
                require(document.operation_id.version == 7)
                validate_ref(document.plan, f"plans/{document.operation_id}.json")

                for ref in (document.checkpoint, document.heads, document.blocks):
                    validate_ref(ref)

            case ReleaseState():
                _state(document)

            case _:
                raise InvalidReleaseDocumentError("Unknown document")

    except (
        ValueError,
        TypeError,
        KeyError,
        AttributeError,
        RecursionError,
        OverflowError,
    ):
        raise InvalidReleaseDocumentError("Invalid archive release fields") from None
