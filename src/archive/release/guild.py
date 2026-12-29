import json
import re
from base64 import b64decode
from datetime import datetime
from hashlib import sha256
from typing import Any
from uuid import UUID

from src.archive.exception import InvalidReleaseDocumentError, ReleaseConflictError
from src.archive.release.models import ActiveRelease, Binding, Plan, Result


def _unique(items: list[tuple[str, Any]]) -> dict[str, Any]:
    value = dict(items)

    if len(value) != len(items):
        raise InvalidReleaseDocumentError("Duplicate Guild field")

    return value


def _invalid_number(value: str) -> None:
    raise InvalidReleaseDocumentError("Invalid Guild number")


def _parse(raw: str) -> dict[str, Any]:
    value = json.loads(
        raw,
        object_pairs_hook=_unique,
        parse_constant=_invalid_number,
        parse_float=_invalid_number,
    )

    if not isinstance(value, dict):
        raise InvalidReleaseDocumentError("Expected a Guild document")

    return value


def _fields(value: dict[str, Any], names: str) -> None:
    if not isinstance(value, dict) or set(value) != set(names.split()):
        raise InvalidReleaseDocumentError("Unexpected Guild fields")


def _binding(data: dict[str, Any]) -> dict[str, Any]:
    _fields(
        data,
        "environment release archive_id expires_at origin schema_version schema_digest target active_release previous",
    )
    _fields(data["origin"], "cluster_id database_id")
    location = "endpoint owner bucket checkpoint_bucket checkpoint_key"
    _fields(data["target"], location)
    origin = data["origin"]

    if (
        not UUID(origin["cluster_id"]).int
        or type(origin["database_id"]) is not int
        or not 0 < origin["database_id"] < 2**32
        or not data["schema_version"].strip()
        or not re.fullmatch("[0-9a-f]{64}", data["schema_digest"])
        or not all(item.strip() for item in data["target"].values())
    ):
        raise InvalidReleaseDocumentError("Invalid source binding")

    previous = data["previous"]

    if previous is not None:
        _fields(previous, "location generation version_id etag digest heads blocks")
        _fields(previous["location"], location)

        for part in ("heads", "blocks"):
            _fields(previous[part], "version_id digest size")

        for pin in (previous, previous["heads"], previous["blocks"]):
            if pin["version_id"].strip() in ("", "null") or not re.fullmatch(
                "[0-9a-f]{64}", pin["digest"]
            ):
                raise InvalidReleaseDocumentError("Unpinned previous inventory")

    if (previous is None) != (data["active_release"] is None):
        raise InvalidReleaseDocumentError("Missing previous release")

    return data


def binding_expiration(binding: Binding) -> datetime:
    data = _binding(_parse(binding.guild_binding))
    allocation = binding.allocation
    expires = datetime.fromisoformat(data["expires_at"])

    if (
        expires.utcoffset() is None
        or data["environment"] != allocation.source.environment
        or data["release"] != allocation.release
        or data["archive_id"] != str(allocation.archive_id)
        or data["target"]["checkpoint_key"]
        != f"archives/{allocation.archive_id}/latest.json"
    ):
        raise InvalidReleaseDocumentError("Binding does not match reservation")

    return expires


def _verify_layout(
    binding: dict[str, Any], receipt: dict[str, Any], pointer: dict[str, Any]
) -> None:
    target = binding["target"]
    paths = [
        f"/{target['bucket']}/",
        f"/{target['checkpoint_bucket']}/{target['checkpoint_key']}",
    ]
    scope = sha256(
        json.dumps(paths, separators=(",", ":"), ensure_ascii=False).encode()
    ).hexdigest()

    if (
        scope != pointer["scope"]
        or not re.fullmatch(r"[1-9][0-9]*(?:\.[0-9]{1,10})?", pointer["cut"])
        or any(
            type(pointer[k]) is not int
            for k in ("size", "layout_revision", "upload_epoch")
        )
        or any(
            type(receipt[k]) is not int or receipt[k] < 0
            for k in ("heads_bytes", "blocks_bytes")
        )
        or pointer["size"] <= 0
        or pointer["layout_revision"] < 0
        or (pointer["layout_revision"] == 0 and pointer["size"] != 32)
        or not all(
            re.fullmatch("[0-9a-f]{64}", pointer[k])
            for k in ("heads", "blocks", "stream_origins")
        )
        or not all(
            UUID(pointer[k]).int for k in ("generation", "writer_id", "heartbeat_id")
        )
        or pointer["writer_id"] == pointer["heartbeat_id"]
    ):
        raise InvalidReleaseDocumentError("Invalid inventory layout")

    previous = binding["previous"]
    baseline = receipt["compared_to"]

    if previous is None:
        if baseline is not None or pointer["layout_revision"] != int(
            pointer["size"] != 32
        ):
            raise InvalidReleaseDocumentError("Unexpected baseline")
        return

    _fields(
        baseline,
        "cut size layout_revision heads blocks stream_origins format_version origin",
    )
    if (
        baseline["format_version"] != 1
        or baseline["origin"] is not None
        or baseline["stream_origins"] is not None
        or any(
            baseline[k] != pointer[k]
            for k in ("cut", "size", "layout_revision", "heads", "blocks")
        )
        or any(
            previous[k]["digest"] != pointer[k]
            or previous[k]["size"] != receipt[k + "_bytes"]
            for k in ("heads", "blocks")
        )
    ):
        raise InvalidReleaseDocumentError("Legacy baseline mismatch")


def validate_plan(plan: Plan) -> None:
    data = _parse(plan.guild_plan)
    _fields(
        data, "operation_id binding receipt checkpoint checkpoint_bytes format_version"
    )

    if (
        type(data["format_version"]) is not int
        or data["format_version"] != 1
        or data["operation_id"] != str(plan.operation_id)
    ):
        raise InvalidReleaseDocumentError("Invalid Guild plan identity")

    checkpoint = data["checkpoint"]
    _fields(
        checkpoint,
        "generation cut size heads blocks format_version layout_revision scope upload_epoch cleanup last_full_cut writer_id heartbeat_id origin stream_origins",
    )
    _fields(
        data["receipt"],
        "cut size layout_revision heads blocks stream_origins format_version origin heads_bytes blocks_bytes compared_to",
    )
    raw = b64decode(data["checkpoint_bytes"], validate=True)
    pointer = _parse(raw.decode())

    if (
        json.dumps(pointer, sort_keys=True) != json.dumps(checkpoint, sort_keys=True)
        or pointer["format_version"] != 5
        or pointer["upload_epoch"] != 0
        or pointer["cleanup"] is not None
        or pointer["last_full_cut"] is not None
        or data["receipt"]["format_version"] != 2
    ):
        raise InvalidReleaseDocumentError("Inconsistent Guild checkpoint")

    binding = _binding(data["binding"])
    receipt = data["receipt"]
    _verify_layout(binding, receipt, pointer)

    if (
        binding["environment"] != plan.source.environment
        or binding["origin"] != pointer["origin"]
    ):
        raise InvalidReleaseDocumentError("Unexpected Guild source")

    for field in (
        "cut",
        "origin",
        "size",
        "layout_revision",
        "heads",
        "blocks",
        "stream_origins",
    ):
        if pointer[field] != receipt[field]:
            raise InvalidReleaseDocumentError("Inconsistent Guild receipt")


def verify_result(plan: Plan, result: Result) -> None:
    data = _parse(plan.guild_plan)
    pointer = data["checkpoint"]
    directory = f"inventory/v1/{pointer['scope']}/{pointer['upload_epoch']:020d}/{pointer['generation']}"
    target = data["binding"]["target"]

    for ref, key, digest in (
        (
            result.checkpoint,
            target["checkpoint_key"],
            sha256(b64decode(data["checkpoint_bytes"])).hexdigest(),
        ),
        (result.heads, f"{directory}/heads", pointer["heads"]),
        (result.blocks, f"{directory}/blocks", pointer["blocks"]),
    ):
        if ref.key != key or ref.sha256 != digest:
            raise InvalidReleaseDocumentError("Result does not match approved files")


def verify_binding(plan: Plan, binding: Binding) -> None:
    if _parse(plan.guild_plan)["binding"] != _binding(_parse(binding.guild_binding)):
        raise InvalidReleaseDocumentError("Plan belongs to another binding")


def verify_predecessor(binding: Binding, active: ActiveRelease | None) -> None:
    data = _binding(_parse(binding.guild_binding))
    previous = data["previous"]

    if active is None:
        if previous is not None:
            raise ReleaseConflictError("Missing active predecessor")
        return

    if (
        active.operation_id is not None
        or previous is None
        or data["active_release"] != active.release
        or active.legacy_location is None
        or previous["location"]["endpoint"] != active.legacy_location.endpoint
        or previous["location"]["owner"] != active.legacy_location.owner
        or previous["location"]["bucket"] != active.legacy_location.bucket
        or previous["location"]["checkpoint_bucket"]
        != active.legacy_location.checkpoint_bucket
        or previous["location"]["checkpoint_key"] != active.evidence.key
        or previous["version_id"] != active.evidence.version_id
        or previous["digest"] != active.evidence.sha256
    ):
        raise ReleaseConflictError("Unexpected predecessor")
