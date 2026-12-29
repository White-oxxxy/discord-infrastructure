from dataclasses import dataclass, replace
from datetime import UTC, datetime

from src.archive.release.models import Plan, ReleaseState, Result
from src.archive.release.transitions import ReleaseTransitions
from src.archive.s3.adapter import S3ReleaseAdapter
from src.archive.s3.models import StoredState
from tests.factories.release import scenario


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class PreparedActivation:
    approved: StoredState
    intended: ReleaseState
    plan: Plan
    result: Result


async def prepare_activation(
    storage: S3ReleaseAdapter, *, migration: bool = False
) -> PreparedActivation:
    flow = scenario(migration=migration)
    initial = await storage.register(flow.initial)
    reservation = await storage.create(flow.binding.allocation)
    binding = replace(flow.binding, reservation=reservation)
    binding_ref = await storage.create(binding)

    pending = ReleaseTransitions.prepare(
        initial.state, binding, binding_ref, now=datetime.now(UTC)
    )
    stored = await storage.advance(initial, pending)

    plan = replace(flow.plan, binding=binding_ref)
    plan_ref = await storage.create(plan)
    submitted = ReleaseTransitions.submit(
        pending, pending.revision, binding, plan, plan_ref, now=datetime.now(UTC)
    )
    stored = await storage.advance(stored, submitted)

    approved = ReleaseTransitions.approve(
        submitted,
        submitted.revision,
        plan_ref,
        operator="operator",
        now=datetime.now(UTC),
    )
    stored = await storage.advance(stored, approved)

    result = replace(flow.result, revision=approved.revision, plan=plan_ref)
    reference = await storage.create(result)
    intended = ReleaseTransitions.activate(
        approved, plan, result, reference, now=datetime.now(UTC)
    )

    return PreparedActivation(
        approved=stored, intended=intended, plan=plan, result=result
    )
