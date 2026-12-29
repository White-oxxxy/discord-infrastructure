from dataclasses import replace
from datetime import datetime
from uuid import uuid7

from src.archive.exception import ReleaseConflictError
from src.archive.release.codec import encode_document, verify_reference
from src.archive.release.guild import (
    binding_expiration,
    verify_binding,
    verify_predecessor,
    verify_result,
)
from src.archive.release.models import (
    ActiveRelease,
    Approval,
    Binding,
    Candidate,
    ObjectRef,
    Plan,
    ReleaseState,
    Result,
    Revision,
    Source,
    Submission,
    WriteOutcome,
)
from src.archive.release.validator import validate_document


def _check(state: ReleaseState, expected: Revision) -> None:
    validate_document(state)

    if state.revision != expected:
        raise ReleaseConflictError("Stale release revision")


def _advance(state: ReleaseState) -> ReleaseState:
    revision = Revision(number=state.revision.number + 1, change_id=uuid7())
    updated = replace(state, revision=revision)
    validate_document(updated)

    return updated


def _pending(state: ReleaseState, expected: Revision, now: datetime) -> Candidate:
    _check(state, expected)
    candidate = state.candidate

    if candidate is None or now.utcoffset() is None or now >= candidate.expires_at:
        raise ReleaseConflictError("No current release candidate")

    return candidate


class ReleaseTransitions:
    @staticmethod
    def register(source: Source, legacy: ActiveRelease | None = None) -> ReleaseState:
        if legacy is not None and legacy.operation_id is not None:
            raise ReleaseConflictError("Expected a legacy checkpoint")

        state = ReleaseState(
            source=source,
            revision=Revision(number=1, change_id=uuid7()),
            active=legacy,
            candidate=None,
            submission=None,
            approval=None,
        )
        validate_document(state)

        return state

    @staticmethod
    def prepare(
        state: ReleaseState, binding: Binding, reference: ObjectRef, *, now: datetime
    ) -> ReleaseState:
        allocation = binding.allocation
        _check(state, allocation.revision)

        if state.candidate is not None or allocation.source != state.source:
            raise ReleaseConflictError("Source unavailable for preparation")

        verify_reference(binding, reference)
        verify_reference(allocation, binding.reservation)
        verify_predecessor(binding, state.active)
        expires = binding_expiration(binding)

        if now.utcoffset() is None or now >= expires:
            raise ReleaseConflictError("Binding expired")

        candidate = Candidate(
            allocation=allocation,
            reservation=binding.reservation,
            binding=reference,
            expires_at=expires,
        )

        return _advance(replace(state, candidate=candidate))

    @staticmethod
    def submit(
        state: ReleaseState,
        expected: Revision,
        binding: Binding,
        plan: Plan,
        reference: ObjectRef,
        *,
        now: datetime,
    ) -> ReleaseState:
        candidate = _pending(state, expected, now)

        if (
            state.submission is not None
            or plan.binding != candidate.binding
            or plan.source != state.source
        ):
            raise ReleaseConflictError("Unexpected submission")

        verify_reference(binding, candidate.binding)
        verify_reference(plan, reference)
        verify_binding(plan, binding)

        submission = Submission(
            operation_id=plan.operation_id, plan=reference, prepared_by=plan.prepared_by
        )

        return _advance(replace(state, submission=submission))

    @staticmethod
    def approve(
        state: ReleaseState,
        expected: Revision,
        plan: ObjectRef,
        *,
        operator: str,
        now: datetime,
    ) -> ReleaseState:
        _pending(state, expected, now)

        if (
            state.approval is not None
            or state.submission is None
            or state.submission.plan != plan
        ):
            raise ReleaseConflictError("No matching submission")

        if (
            not operator.strip()
            or operator.strip() == state.submission.prepared_by.strip()
        ):
            raise ReleaseConflictError("Independent approval required")

        approval = Approval(operator=operator, approved_at=now, plan=plan)

        return _advance(replace(state, approval=approval))

    @staticmethod
    def activate(
        state: ReleaseState,
        plan: Plan,
        result: Result,
        reference: ObjectRef,
        *,
        now: datetime,
    ) -> ReleaseState:
        candidate = _pending(state, result.revision, now)
        approval = state.approval

        if (
            approval is None
            or approval.approved_at > now
            or plan.source != state.source
            or plan.binding != candidate.binding
            or state.submission is None
            or plan.prepared_by != state.submission.prepared_by
            or result.source != state.source
            or result.plan != approval.plan
            or result.operation_id != plan.operation_id
        ):
            raise ReleaseConflictError("Activation not approved")

        verify_reference(plan, approval.plan)
        verify_reference(result, reference)
        verify_result(plan, result)
        active = ActiveRelease(
            release=candidate.allocation.release,
            evidence=reference,
            operation_id=result.operation_id,
        )

        return _advance(
            replace(
                state, active=active, candidate=None, submission=None, approval=None
            )
        )

    @staticmethod
    def revoke(state: ReleaseState, expected: Revision) -> ReleaseState:
        _check(state, expected)

        if state.candidate is None:
            raise ReleaseConflictError("No pending operation to revoke")

        return _advance(replace(state, candidate=None, submission=None, approval=None))

    @staticmethod
    def reconcile(
        before: ReleaseState, intended: ReleaseState, current: ReleaseState
    ) -> WriteOutcome:
        previous = encode_document(before)
        proposed = encode_document(intended)
        observed = encode_document(current)

        if (
            intended.source != before.source
            or intended.revision.number != before.revision.number + 1
            or intended.revision.change_id == before.revision.change_id
        ):
            raise ReleaseConflictError("Not a single transition")

        if observed == proposed:
            return WriteOutcome.APPLIED

        if observed == previous:
            return WriteOutcome.UNCHANGED

        return WriteOutcome.CONFLICT
