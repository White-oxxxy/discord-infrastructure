from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from src.archive.admission.exception import ReleaseAdmissionError
from src.archive.admission.models import (
    ReleaseDecision,
    ReviewEvidence,
    ReviewRequest,
    WorkflowRun,
)
from src.archive.admission.policy import AdmissionPolicy, identity
from src.archive.admission.request import decode_record, record_digest, state_digest
from src.archive.release.codec import verify_reference
from src.archive.release.guild import (
    binding_expiration,
    verify_binding,
    verify_predecessor,
)
from src.archive.release.models import Binding, ObjectRef, Plan, ReleaseState
from src.archive.release.transitions import ReleaseTransitions


def _utc_now() -> datetime:
    return datetime.now(UTC)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ReleaseAdmission:
    policy: AdmissionPolicy
    clock: Callable[[], datetime] = _utc_now

    def _now(self) -> datetime:
        now = self.clock()

        if now.utcoffset() is None:
            raise ReleaseAdmissionError("Release clock must provide an aware timestamp")

        return now.astimezone(UTC)

    def pin(
        self,
        run: WorkflowRun,
        state: ReleaseState,
        binding: Binding,
        plan: Plan,
        reference: ObjectRef,
    ) -> ReviewRequest:
        self.policy.check_run(run)
        settings = self.policy.settings
        now = self._now()

        if (
            state.source != settings.source
            or state.candidate is not None
            or binding.allocation.source != state.source
            or binding.allocation.revision != state.revision
            or plan.source != state.source
            or plan.prepared_by != identity(run.actor)
        ):
            raise ReleaseAdmissionError(
                "Plan does not match the run and original source"
            )

        verify_reference(binding.allocation, binding.reservation)
        verify_reference(binding, plan.binding)
        verify_reference(plan, reference)
        verify_binding(plan, binding)
        verify_predecessor(binding, state.active)
        expires = binding_expiration(binding).astimezone(UTC)

        if expires <= now:
            raise ReleaseAdmissionError("Binding has expired")

        if (expires - now).total_seconds() > settings.max_age_seconds:
            expires = now + timedelta(seconds=settings.max_age_seconds)

        return ReviewRequest(
            policy_version=settings.policy_version,
            run=run,
            environment_id=settings.environment_id,
            source=state.source,
            revision=state.revision,
            state_digest=state_digest(state),
            operation_id=plan.operation_id,
            binding=plan.binding,
            plan=reference,
            prepared_at=now,
            expires_at=expires,
        )

    def authorize(
        self,
        request: ReviewRequest,
        evidence: ReviewEvidence,
        state: ReleaseState,
        binding: Binding,
        plan: Plan,
    ) -> ReleaseDecision:
        now = self._now()
        review = self.policy.check_review(request, evidence, now)

        if (
            record_digest(request) != evidence.request_digest
            or request.revision != state.revision
            or request.state_digest != state_digest(state)
            or request.source != state.source
            or plan.prepared_by != identity(request.run.actor)
            or request.operation_id != plan.operation_id
            or request.binding != plan.binding
        ):
            raise ReleaseAdmissionError("The reviewed request has changed")

        pending = ReleaseTransitions.prepare(state, binding, request.binding, now=now)
        submitted = ReleaseTransitions.submit(
            pending, pending.revision, binding, plan, request.plan, now=now
        )
        approved = ReleaseTransitions.approve(
            submitted,
            submitted.revision,
            request.plan,
            operator=identity(review.reviewer),
            now=now,
        )

        return ReleaseDecision(
            request=request,
            review=review,
            checked_at=now,
            pending=pending,
            submitted=submitted,
            approved=approved,
        )

    def remaining(
        self,
        saved: bytes,
        evidence: ReviewEvidence,
        current: ReleaseState,
        *,
        expected_digest: str,
    ) -> tuple[ReleaseState, ...]:
        decision = decode_record(
            saved, ReleaseDecision, expected_digest=expected_digest
        )
        now = self._now()
        request = decision.request
        review = self.policy.check_review(request, evidence, now)

        if (
            evidence.request_digest != record_digest(request)
            or review != decision.review
            or not request.prepared_at <= decision.checked_at <= now
        ):
            raise ReleaseAdmissionError("Decision no longer matches the review")

        steps = (decision.pending, decision.submitted, decision.approved)
        observed = state_digest(current)

        if observed == request.state_digest:
            return steps

        for index, step in enumerate(steps):
            if observed == state_digest(step):
                return steps[index + 1 :]

        raise ReleaseAdmissionError("Unexpected intermediate release state")
