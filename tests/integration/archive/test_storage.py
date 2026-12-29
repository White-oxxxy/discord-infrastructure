import asyncio
from dataclasses import replace
from datetime import UTC, datetime
from unittest.mock import patch

import pytest

from src.archive.exception import ReleaseConflictError
from src.archive.release.codec import encode_document
from src.archive.release.models import Plan, Reservation, Result
from src.archive.release.transitions import ReleaseTransitions
from src.archive.s3.adapter import S3ReleaseAdapter
from src.archive.s3.exception import (
    ReleaseNotFoundError,
    ReleaseStorageError,
    ReleaseWriteUnconfirmedError,
)
from tests.factories.archive_storage import prepare_activation
from tests.factories.release import scenario


@pytest.mark.parametrize("migration", [False, True])
async def test_release_lifecycle(storage: S3ReleaseAdapter, migration: bool) -> None:
    flow = await prepare_activation(storage, migration=migration)
    active = await storage.advance(flow.approved, flow.intended)

    assert await storage.current(active.state.source) == active
    assert active.state.active is not None
    assert active.state.active.operation_id == flow.plan.operation_id
    assert active.state.revision.number == 5
    assert await storage.load(active.state.active.evidence, Result) == flow.result
    assert await storage.load(flow.result.plan, Plan) == flow.plan
    assert await storage.advance(flow.approved, flow.intended) == active


async def test_marker_blocks_reuse_and_registration(storage: S3ReleaseAdapter) -> None:
    flow = scenario()
    ref = await storage.create(flow.binding.allocation)
    assert await storage.create(flow.binding.allocation) == ref

    with pytest.raises(ReleaseConflictError):
        await storage.create(replace(flow.binding.allocation, release="different"))

    initial = await storage.register(flow.initial)
    assert await storage.register(flow.initial) == initial

    for key in (ref.key, initial.reference.key):
        await storage.objects.client.delete_object(
            Bucket=storage.objects.settings.bucket, Key=key
        )

    with pytest.raises(ReleaseConflictError):
        await storage.create(flow.binding.allocation)

    with pytest.raises(ReleaseConflictError):
        await storage.register(flow.initial)

    with pytest.raises(ReleaseNotFoundError):
        await storage.current(flow.initial.source)


async def test_same_bytes_with_new_version_are_not_the_original(
    storage: S3ReleaseAdapter,
) -> None:
    flow = scenario()
    initial = await storage.register(flow.initial)
    client = storage.objects.client
    bucket = storage.objects.settings.bucket
    pin = await storage.create(flow.binding.allocation)

    with pytest.raises(ReleaseConflictError):
        await storage.load(replace(pin, version_id="other"), Reservation)

    await client.put_object(
        Bucket=bucket, Key=pin.key, Body=encode_document(flow.binding.allocation)
    )
    with pytest.raises(ReleaseConflictError):
        await storage.load(pin, Reservation)

    await client.put_object(
        Bucket=bucket, Key=initial.reference.key, Body=encode_document(flow.initial)
    )
    current = await storage.current(flow.initial.source)
    assert current.etag == initial.etag
    assert current.reference.version_id != initial.reference.version_id

    with pytest.raises(ReleaseConflictError, match="Stale"):
        await storage.advance(initial, flow.pending)


async def test_versioning_suspended(storage: S3ReleaseAdapter) -> None:
    await storage.objects.client.put_bucket_versioning(
        Bucket=storage.objects.settings.bucket,
        VersioningConfiguration={"Status": "Suspended"},
    )

    with pytest.raises(ReleaseStorageError, match="versioning"):
        await storage.register(scenario().initial)


async def test_concurrent_revoke_and_activate(storage: S3ReleaseAdapter) -> None:
    flow = await prepare_activation(storage)
    before = flow.approved.state
    revoked = ReleaseTransitions.revoke(before, before.revision)
    barrier = asyncio.Barrier(2)
    client = storage.objects.client
    put = client.put_object

    async def concurrent(**kwargs):
        assert kwargs["IfMatch"] == flow.approved.etag
        await asyncio.wait_for(barrier.wait(), timeout=5)
        return await put(**kwargs)

    with patch.object(client, "put_object", side_effect=concurrent):
        outcomes = await asyncio.gather(
            storage.advance(flow.approved, flow.intended),
            storage.advance(flow.approved, revoked),
            return_exceptions=True,
        )

    winner = await storage.current(before.source)
    assert outcomes.count(winner) == 1
    assert sum(isinstance(item, ReleaseConflictError) for item in outcomes) == 1
    assert winner.state in (flow.intended, revoked)


@pytest.mark.parametrize("operation", ["create", "register", "activate"])
async def test_lost_response_confirmed_without_repeating_put(
    storage: S3ReleaseAdapter, operation: str
) -> None:
    flow = await prepare_activation(storage) if operation == "activate" else None
    client = storage.objects.client
    put = client.put_object

    async def lost(**kwargs):
        await put(**kwargs)
        raise TimeoutError

    with patch.object(client, "put_object", side_effect=lost) as writes:
        if flow is not None:
            current = await storage.advance(flow.approved, flow.intended)
            assert current.state == flow.intended
        elif operation == "register":
            initial = scenario().initial
            assert (await storage.register(initial)).state == initial
        else:
            reservation = scenario().binding.allocation
            pin = await storage.create(reservation)
            assert await storage.load(pin, Reservation) == reservation

        writes.assert_called_once()


async def test_timeout_without_write_keeps_previous_state(
    storage: S3ReleaseAdapter,
) -> None:
    flow = await prepare_activation(storage)

    with patch.object(
        storage.objects.client, "put_object", side_effect=TimeoutError
    ) as writes:
        with pytest.raises(ReleaseWriteUnconfirmedError):
            await storage.advance(flow.approved, flow.intended)

        writes.assert_called_once()

    assert await storage.current(flow.intended.source) == flow.approved


async def test_intervening_copy_is_not_confirmed_even_if_etag_matches(
    storage: S3ReleaseAdapter,
) -> None:
    flow = await prepare_activation(storage)
    client = storage.objects.client
    put = client.put_object

    async def intervening(**kwargs):
        await put(
            Bucket=storage.objects.settings.bucket,
            Key=flow.approved.reference.key,
            Body=encode_document(flow.approved.state),
        )
        return await put(**kwargs)

    with patch.object(client, "put_object", side_effect=intervening):
        with pytest.raises(ReleaseConflictError, match="intervening"):
            await storage.advance(flow.approved, flow.intended)

    with pytest.raises(ReleaseConflictError, match="intervening"):
        await storage.advance(flow.approved, flow.intended)


@pytest.mark.parametrize("part", ["binding", "reservation", "plan", "result"])
async def test_missing_evidence_prevents_activation_but_not_revocation(
    storage: S3ReleaseAdapter, part: str
) -> None:
    flow = await prepare_activation(storage)
    before = flow.approved.state
    assert before.candidate is not None
    assert before.submission is not None
    assert flow.intended.active is not None
    references = {
        "binding": before.candidate.binding,
        "reservation": before.candidate.reservation,
        "plan": before.submission.plan,
        "result": flow.intended.active.evidence,
    }
    await storage.objects.client.delete_object(
        Bucket=storage.objects.settings.bucket, Key=references[part].key
    )

    with pytest.raises(ReleaseConflictError):
        await storage.advance(flow.approved, flow.intended)

    assert await storage.current(before.source) == flow.approved
    cancelled = ReleaseTransitions.revoke(before, before.revision)
    assert (await storage.advance(flow.approved, cancelled)).state == cancelled


async def test_revoked_approval_does_not_restore_access(
    storage: S3ReleaseAdapter,
) -> None:
    flow = await prepare_activation(storage, migration=True)
    before = flow.approved.state
    revoked = ReleaseTransitions.revoke(before, before.revision)
    current = await storage.advance(flow.approved, revoked)

    with pytest.raises(ReleaseConflictError):
        await storage.advance(flow.approved, flow.intended)

    assert await storage.current(before.source) == current
    assert current.state.active == before.active


async def test_expired_before_conditional_write_blocks_activation_only(
    storage: S3ReleaseAdapter,
) -> None:
    flow = await prepare_activation(storage)
    before = flow.approved.state
    revoked = ReleaseTransitions.revoke(before, before.revision)

    with patch("src.archive.s3.adapter.datetime") as clock:
        clock.now.return_value = datetime(2031, 1, 1, tzinfo=UTC)

        with pytest.raises(ReleaseConflictError, match="expired"):
            await storage.advance(flow.approved, flow.intended)

        assert await storage.current(before.source) == flow.approved
        assert (await storage.advance(flow.approved, revoked)).state == revoked
