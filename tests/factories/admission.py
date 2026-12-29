from dataclasses import dataclass, replace

from src.archive.admission.models import (
    Account,
    EnvironmentReview,
    ReviewEvidence,
    ReviewRequest,
    WorkflowRun,
)
from src.archive.admission.policy import AdmissionPolicy
from src.archive.admission.request import record_digest
from src.archive.admission.service import ReleaseAdmission
from src.archive.admission.settings import AdmissionSettings
from src.archive.release.models import Plan
from tests.factories.release import NOW, Scenario, reference, scenario


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class AdmissionCase:
    flow: Scenario
    service: ReleaseAdmission
    request: ReviewRequest
    evidence: ReviewEvidence
    plan: Plan


def admission_case(*, migration: bool = False) -> AdmissionCase:
    flow = scenario(migration=migration)
    settings = AdmissionSettings(
        policy_version="test-policy-1",
        source=flow.initial.source,
        repository_id=101,
        workflow_id=202,
        environment_id=303,
        ref="refs/heads/develop",
        commit_sha="a" * 40,
        preparer_ids=frozenset({1, 2}),
        reviewer_ids=frozenset({1, 2, 3}),
        max_age_seconds=900,
    )
    service = ReleaseAdmission(
        policy=AdmissionPolicy(settings=settings), clock=lambda: NOW
    )
    run = WorkflowRun(
        repository_id=101,
        workflow_id=202,
        run_id=404,
        attempt=1,
        event="workflow_dispatch",
        ref=settings.ref,
        commit_sha=settings.commit_sha,
        actor=Account(id=1, kind="User"),
    )
    plan = replace(flow.plan, prepared_by="github:1")
    pin = reference(flow.result.plan.key, plan)
    request = service.pin(run, flow.initial, flow.binding, plan, pin)
    review = EnvironmentReview(
        environment_id=303, reviewer=Account(id=2, kind="User"), state="approved"
    )
    evidence = ReviewEvidence(
        run=run,
        request_digest=record_digest(request),
        complete=True,
        reviews=(review,),
    )

    return AdmissionCase(
        flow=flow, service=service, request=request, evidence=evidence, plan=plan
    )
