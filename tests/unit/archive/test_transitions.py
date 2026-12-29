from dataclasses import replace
from datetime import timedelta, timezone

import pytest

from src.archive.exception import ArchiveReleaseError, ReleaseConflictError
from src.archive.release.models import WriteOutcome
from src.archive.release.transitions import ReleaseTransitions as Releases
from tests.factories.release import NOW, reference, scenario


@pytest.mark.parametrize("migration", [False, True])
def test_only_activation_switches_source(migration: bool) -> None:
    flow = scenario(migration=migration)
    active = Releases.activate(
        flow.approved, flow.plan, flow.result, flow.result_ref, now=NOW
    )
    states = (flow.initial, flow.pending, flow.submitted, flow.approved, active)

    assert [state.revision.number for state in states] == [1, 2, 3, 4, 5]
    assert len({state.revision.change_id for state in states}) == 5
    assert all(state.active == flow.initial.active for state in states[:-1])
    assert active.active is not None
    assert active.active.evidence == flow.result_ref
    assert active.active.operation_id == flow.plan.operation_id
    assert active.candidate is active.submission is active.approval is None

    with pytest.raises(ReleaseConflictError):
        Releases.revoke(active, active.revision)


@pytest.mark.parametrize("phase", ["pending", "submitted", "approved"])
def test_revocation_preserves_predecessor_and_invalidates_old_reservation(
    phase: str,
) -> None:
    flow = scenario(migration=True)
    state = getattr(flow, phase)
    cancelled = Releases.revoke(state, state.revision)
    assert cancelled.active == flow.initial.active
    assert cancelled.candidate is None

    with pytest.raises(ReleaseConflictError):
        Releases.prepare(cancelled, flow.binding, flow.plan.binding, now=NOW)

    with pytest.raises(ReleaseConflictError):
        Releases.activate(cancelled, flow.plan, flow.result, flow.result_ref, now=NOW)


def test_lost_response_requires_exact_state() -> None:
    flow = scenario()
    before = flow.approved
    intended = Releases.activate(
        before, flow.plan, flow.result, flow.result_ref, now=NOW
    )
    competing = Releases.revoke(before, before.revision)

    assert Releases.reconcile(before, intended, intended) == WriteOutcome.APPLIED
    assert Releases.reconcile(before, intended, before) == WriteOutcome.UNCHANGED
    assert Releases.reconcile(before, intended, competing) == WriteOutcome.CONFLICT
    assert (
        Releases.reconcile(
            before, intended, replace(competing, revision=intended.revision)
        )
        == WriteOutcome.CONFLICT
    )


def test_reject_competing_revision_with_same_number() -> None:
    flow = scenario()
    other = scenario()
    assert flow.initial.revision.number == other.initial.revision.number

    with pytest.raises(ReleaseConflictError):
        Releases.prepare(flow.initial, other.binding, other.plan.binding, now=NOW)


def test_reject_different_legacy_version() -> None:
    flow = scenario(migration=True)
    active = flow.initial.active
    assert active is not None
    changed = replace(active, evidence=replace(active.evidence, version_id="changed"))

    with pytest.raises(ReleaseConflictError):
        Releases.prepare(
            replace(flow.initial, active=changed),
            flow.binding,
            flow.plan.binding,
            now=NOW,
        )


def test_reject_replacement_and_self_approval() -> None:
    flow = scenario()
    submitted = flow.submitted
    pin = flow.result.plan

    with pytest.raises(ReleaseConflictError):
        Releases.approve(
            submitted, submitted.revision, pin, operator="creator", now=NOW
        )

    with pytest.raises(ReleaseConflictError):
        Releases.approve(
            submitted,
            submitted.revision,
            replace(pin, version_id="two"),
            operator="other",
            now=NOW,
        )

    with pytest.raises(ReleaseConflictError):
        Releases.submit(
            submitted, submitted.revision, flow.binding, flow.plan, pin, now=NOW
        )

    with pytest.raises(ReleaseConflictError):
        Releases.activate(submitted, flow.plan, flow.result, flow.result_ref, now=NOW)


def test_expiration_blocks_approval_and_activation_but_allows_revocation() -> None:
    flow = scenario()
    assert flow.approved.candidate is not None
    expires = flow.approved.candidate.expires_at

    with pytest.raises(ReleaseConflictError):
        Releases.approve(
            flow.submitted,
            flow.submitted.revision,
            flow.result.plan,
            operator="reviewer",
            now=expires,
        )

    for now in (expires, NOW - timedelta(seconds=1)):
        with pytest.raises(ReleaseConflictError):
            Releases.activate(
                flow.approved, flow.plan, flow.result, flow.result_ref, now=now
            )

    assert Releases.revoke(flow.approved, flow.approved.revision).candidate is None


@pytest.mark.parametrize("part", ["checkpoint", "heads", "blocks"])
def test_reject_substituted_result_even_with_new_digest(part: str) -> None:
    flow = scenario()
    changed = replace(getattr(flow.result, part), sha256="0" * 64)
    result = replace(flow.result, **{part: changed})
    pin = reference(flow.result_ref.key, result)

    with pytest.raises(ArchiveReleaseError):
        Releases.activate(flow.approved, flow.plan, result, pin, now=NOW)


def test_reject_plan_for_a_different_binding() -> None:
    flow = scenario()
    plan = replace(
        flow.plan,
        guild_plan=flow.plan.guild_plan.replace("s3.example.org", "other.example.org"),
    )
    pin = reference(flow.result.plan.key, plan)

    with pytest.raises(ArchiveReleaseError):
        Releases.submit(
            flow.pending, flow.pending.revision, flow.binding, plan, pin, now=NOW
        )


def test_equivalent_instant_does_not_confirm_different_state_bytes() -> None:
    flow = scenario()
    approval = flow.approved.approval
    assert approval is not None
    local = approval.approved_at.astimezone(timezone(timedelta(hours=3)))
    changed = replace(flow.approved, approval=replace(approval, approved_at=local))

    assert changed == flow.approved
    assert (
        Releases.reconcile(flow.submitted, flow.approved, changed)
        == WriteOutcome.CONFLICT
    )


def test_reject_approval_with_wrong_prepared_by_on_activation() -> None:
    flow = scenario()
    submission = flow.approved.submission
    assert submission is not None
    changed = replace(
        flow.approved, submission=replace(submission, prepared_by="another")
    )

    with pytest.raises(ReleaseConflictError):
        Releases.activate(changed, flow.plan, flow.result, flow.result_ref, now=NOW)


@pytest.mark.parametrize("field", ["endpoint", "owner", "bucket", "checkpoint_bucket"])
def test_predecessor_requires_the_registered_storage_location(field: str) -> None:
    flow = scenario(migration=True)
    active = flow.initial.active
    assert active is not None
    assert active.legacy_location is not None
    location = replace(active.legacy_location, **{field: "different"})
    initial = replace(flow.initial, active=replace(active, legacy_location=location))

    with pytest.raises(ReleaseConflictError):
        Releases.prepare(initial, flow.binding, flow.plan.binding, now=NOW)
