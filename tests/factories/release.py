import json
from base64 import b64decode
from dataclasses import dataclass
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from uuid import UUID

from src.archive.release.codec import encode_document
from src.archive.release.models import (
    ActiveRelease,
    Binding,
    Document,
    LegacyLocation,
    ObjectRef,
    Plan,
    ReleaseState,
    Reservation,
    Result,
    Source,
)
from src.archive.release.transitions import ReleaseTransitions

NOW = datetime(2026, 12, 28, tzinfo=UTC)


def reference(key: str, document: Document) -> ObjectRef:
    return ObjectRef(
        key=key, version_id="one", sha256=sha256(encode_document(document)).hexdigest()
    )


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Scenario:
    initial: ReleaseState
    pending: ReleaseState
    submitted: ReleaseState
    approved: ReleaseState
    binding: Binding
    plan: Plan
    result: Result
    result_ref: ObjectRef


def scenario(*, migration: bool = False) -> Scenario:
    source = Source(environment="test", name="guild/event-store")
    sample = "migration.json" if migration else "initial.json"
    raw = (
        (Path(__file__).parents[1] / "fixtures" / "archive" / sample)
        .read_text()
        .strip()
    )
    data = json.loads(raw)
    predecessor = None

    if migration:
        predecessor = ActiveRelease(
            release="legacy",
            operation_id=None,
            legacy_location=LegacyLocation(
                endpoint="https://s3.example.org",
                owner="123456789012",
                bucket="data",
                checkpoint_bucket="receipts",
            ),
            evidence=ObjectRef(
                key="legacy/latest.json", version_id="old", sha256="c" * 64
            ),
        )

    initial = ReleaseTransitions.register(source, predecessor)
    allocation = Reservation(
        source=source,
        revision=initial.revision,
        release="next",
        archive_id=UUID(data["binding"]["archive_id"]),
    )
    binding = Binding(
        allocation=allocation,
        reservation=reference(f"reservations/{allocation.archive_id}.json", allocation),
        guild_binding=json.dumps(data["binding"], separators=(",", ":")),
    )
    binding_ref = reference("bindings/next.json", binding)
    pending = ReleaseTransitions.prepare(initial, binding, binding_ref, now=NOW)
    operation = UUID(data["operation_id"])
    plan = Plan(
        source=source,
        binding=binding_ref,
        operation_id=operation,
        prepared_by="creator",
        guild_plan=raw,
    )
    pin = reference(f"plans/{operation}.json", plan)
    submitted = ReleaseTransitions.submit(
        pending, pending.revision, binding, plan, pin, now=NOW
    )
    approved = ReleaseTransitions.approve(
        submitted, submitted.revision, pin, operator="reviewer", now=NOW
    )
    pointer = data["checkpoint"]
    directory = f"inventory/v1/{pointer['scope']}/{0:020d}/{pointer['generation']}"
    result = Result(
        source=source,
        revision=approved.revision,
        operation_id=operation,
        plan=pin,
        checkpoint=ObjectRef(
            key=data["binding"]["target"]["checkpoint_key"],
            version_id="root",
            sha256=sha256(b64decode(data["checkpoint_bytes"])).hexdigest(),
        ),
        heads=ObjectRef(
            key=f"{directory}/heads", version_id="h", sha256=pointer["heads"]
        ),
        blocks=ObjectRef(
            key=f"{directory}/blocks", version_id="b", sha256=pointer["blocks"]
        ),
    )

    return Scenario(
        initial=initial,
        pending=pending,
        submitted=submitted,
        approved=approved,
        binding=binding,
        plan=plan,
        result=result,
        result_ref=reference(f"results/{operation}.json", result),
    )
