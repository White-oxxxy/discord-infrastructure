import json
from base64 import b64encode
from dataclasses import replace

import pytest

from src.archive.exception import InvalidReleaseDocumentError
from src.archive.release.codec import (
    decode_document,
    document_key,
    encode_document,
    verify_document,
)
from src.archive.release.models import Plan, ReleaseState
from tests.factories.release import scenario


@pytest.mark.parametrize("migration", [False, True])
def test_release_documents_keep_guild_bytes(migration: bool) -> None:
    flow = scenario(migration=migration)

    for document in (
        flow.binding.allocation,
        flow.binding,
        flow.plan,
        flow.result,
        flow.initial,
        flow.pending,
        flow.submitted,
        flow.approved,
    ):
        raw = encode_document(document)
        assert decode_document(raw, type(document)) == document

    raw = encode_document(flow.plan)
    loaded = verify_document(raw, flow.result.plan, Plan)
    assert loaded.guild_plan.encode() == flow.plan.guild_plan.encode()


@pytest.mark.parametrize(
    ("before", "after"),
    [
        (b'"format_version":1', b'"format_version":2'),
        (b'"kind":"state"', b'"kind":"plan"'),
        (b'"data":', b'"extra":1,"data":'),
        (b'"number":4', b'"number":0,"number":4'),
        (b'"number":4', b'"number":true'),
        (b'"approval":{', b'"approval":{"extra":0,'),
        (b'"version_id":"one"', b'"version_id":"null"'),
    ],
)
def test_invalid_document_rejected(before: bytes, after: bytes) -> None:
    original = encode_document(scenario().approved)
    damaged = original.replace(before, after, 1)
    assert original != damaged

    with pytest.raises(InvalidReleaseDocumentError):
        decode_document(damaged, ReleaseState)


@pytest.mark.parametrize("field", ["operation_id", "checkpoint_bytes", "cut"])
def test_reject_duplicate_guild_field(field: str) -> None:
    plan = scenario().plan
    damaged = plan.guild_plan.replace(f'"{field}":', f'"{field}":null,"{field}":', 1)

    with pytest.raises(InvalidReleaseDocumentError):
        encode_document(replace(plan, guild_plan=damaged))


def test_reject_unpinned_bytes_and_invalid_state() -> None:
    flow = scenario()

    with pytest.raises(InvalidReleaseDocumentError):
        verify_document(
            encode_document(flow.plan), replace(flow.result.plan, sha256="0" * 64), Plan
        )

    with pytest.raises(InvalidReleaseDocumentError):
        encode_document(replace(flow.approved, submission=None))


def test_state_key_belongs_to_source_across_releases() -> None:
    flow = scenario()
    other = scenario(migration=True)
    key = "sources/test/guild/event-store/state.json"
    assert document_key(flow.initial) == document_key(other.approved) == key

    for pin in (
        replace(flow.result.plan, key="plans/foreign.json"),
        replace(flow.result.plan, version_id="null"),
    ):
        with pytest.raises(InvalidReleaseDocumentError):
            verify_document(encode_document(flow.plan), pin, Plan)


@pytest.mark.parametrize(
    "change", ["baseline", "scope", "revision", "version", "cut", "hash"]
)
def test_migration_must_preserve_source_and_scope(change: str) -> None:
    plan = scenario(migration=True).plan
    data = json.loads(plan.guild_plan)
    pointer = data["checkpoint"]

    match change:
        case "baseline":
            data["receipt"]["compared_to"] = None
        case "scope":
            pointer["scope"] = "a" * 64
        case "revision":
            data["receipt"]["compared_to"]["layout_revision"] = 3
        case "version":
            data["binding"]["previous"]["heads"]["version_id"] = "null"
        case "cut":
            pointer["cut"] = data["receipt"]["cut"] = "invalid"
        case "hash":
            data["binding"]["previous"]["blocks"]["digest"] = "b" * 64

    data["checkpoint_bytes"] = b64encode(json.dumps(pointer).encode()).decode()

    with pytest.raises(InvalidReleaseDocumentError):
        encode_document(replace(plan, guild_plan=json.dumps(data)))
