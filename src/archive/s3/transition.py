from dataclasses import dataclass, replace
from datetime import UTC, datetime

from src.archive.exception import ReleaseConflictError
from src.archive.release.codec import encode_document
from src.archive.release.guild import verify_binding
from src.archive.release.models import (
    Binding,
    Candidate,
    Plan,
    ReleaseState,
    Reservation,
    Result,
)
from src.archive.release.transitions import ReleaseTransitions
from src.archive.s3.documents import ReleaseDocuments


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ReleaseTransitionValidator:
    documents: ReleaseDocuments

    async def validate(self, before: ReleaseState, after: ReleaseState) -> None:
        if (
            after.source != before.source
            or after.revision.number != before.revision.number + 1
            or after.revision.change_id == before.revision.change_id
        ):
            raise ReleaseConflictError("Expected the next source revision")

        expected = await self._rebuild(before, after)

        expected = replace(expected, revision=after.revision)

        if encode_document(expected) != encode_document(after):
            raise ReleaseConflictError("Unexpected release transition")

    async def _binding(self, candidate: Candidate) -> Binding:
        binding = await self.documents.load(candidate.binding, Binding)
        reservation = await self.documents.load(candidate.reservation, Reservation)

        if (
            binding.reservation != candidate.reservation
            or binding.allocation != reservation
            or reservation != candidate.allocation
        ):
            raise ReleaseConflictError("Reservation changed")

        return binding

    async def _plan(self, state: ReleaseState) -> Plan:
        if state.candidate is None or state.submission is None:
            raise ReleaseConflictError("Missing submitted plan")

        binding = await self._binding(state.candidate)
        plan = await self.documents.load(state.submission.plan, Plan)

        if (
            plan.source != state.source
            or plan.binding != state.candidate.binding
            or plan.operation_id != state.submission.operation_id
            or plan.prepared_by != state.submission.prepared_by
        ):
            raise ReleaseConflictError("Submitted plan changed")

        verify_binding(plan, binding)

        return plan

    async def _rebuild(self, before: ReleaseState, after: ReleaseState) -> ReleaseState:
        candidate = after.candidate

        if candidate is None:
            if after.active == before.active:
                return ReleaseTransitions.revoke(before, before.revision)

            if after.active is None or before.approval is None:
                raise ReleaseConflictError("Activation requires approval")

            plan = await self._plan(before)
            reference = after.active.evidence
            result = await self.documents.load(reference, Result)

            return ReleaseTransitions.activate(
                before, plan, result, reference, now=datetime.now(UTC)
            )

        if before.candidate is None:
            binding = await self._binding(candidate)

            return ReleaseTransitions.prepare(
                before, binding, candidate.binding, now=datetime.now(UTC)
            )

        if before.submission is None and after.submission is not None:
            binding = await self._binding(before.candidate)
            reference = after.submission.plan
            plan = await self.documents.load(reference, Plan)

            return ReleaseTransitions.submit(
                before, before.revision, binding, plan, reference, now=datetime.now(UTC)
            )

        approval = after.approval

        if approval is None or approval.approved_at > datetime.now(UTC):
            raise ReleaseConflictError("Invalid approval time")

        await self._plan(before)

        return ReleaseTransitions.approve(
            before,
            before.revision,
            approval.plan,
            operator=approval.operator,
            now=approval.approved_at,
        )
