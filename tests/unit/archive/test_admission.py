from dataclasses import replace
from datetime import timedelta
from uuid import uuid7

import pytest

from src.archive.admission.exception import ReleaseAdmissionError
from src.archive.admission.models import Account, ReleaseDecision
from src.archive.admission.request import encode_record, record_digest
from src.archive.exception import ArchiveReleaseError
from src.archive.release.transitions import ReleaseTransitions
from tests.factories.admission import AdmissionCase, admission_case
from tests.factories.release import NOW, reference


def authorize(case: AdmissionCase) -> ReleaseDecision:
    return case.service.authorize(
        case.request, case.evidence, case.flow.initial, case.flow.binding, case.plan
    )


@pytest.mark.parametrize("migration", [False, True])
def test_review_controls_only_pending_operations(migration: bool) -> None:
    case = admission_case(migration=migration)
    service = replace(case.service, clock=lambda: NOW + timedelta(seconds=10))
    decision = authorize(replace(case, service=service))
    approved = decision.approved

    assert approved.active == case.flow.initial.active
    assert approved.submission is not None
    assert approved.submission.prepared_by == "github:1"
    assert approved.approval is not None
    assert approved.approval.operator == "github:2"
    assert approved.approval.approved_at == NOW + timedelta(seconds=10)
    assert approved.approval.plan == case.request.plan

    steps = (decision.pending, decision.submitted, approved)

    for index, current in enumerate((case.flow.initial, *steps)):
        assert (
            service.remaining(
                encode_record(decision),
                case.evidence,
                current,
                expected_digest=record_digest(decision),
            )
            == steps[index:]
        )


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("attempt", 2),
        ("attempt", True),
        ("repository_id", 102),
        ("workflow_id", 203),
        ("run_id", 405),
        ("run_id", False),
        ("ref", "refs/heads/other"),
        ("event", "pull_request"),
        ("commit_sha", "b" * 40),
        ("actor", Account(id=2, kind="User")),
        ("actor", Account(id=1, kind="Bot")),
        ("actor", Account(id=True, kind="User")),
    ],
)
def test_wrong_run_rejected(field: str, value: object) -> None:
    case = admission_case()
    run = replace(case.evidence.run, **{field: value})

    with pytest.raises(ReleaseAdmissionError):
        authorize(replace(case, evidence=replace(case.evidence, run=run)))


@pytest.mark.parametrize(
    "change",
    [
        "empty",
        "duplicate",
        "rejected",
        "incomplete",
        "environment",
        "self",
        "bot",
        "unknown",
        "bool",
        "missing",
    ],
)
def test_only_one_independent_authorized_human_review(change: str) -> None:
    case = admission_case()
    evidence = case.evidence
    review = evidence.reviews[0]
    reviews = (review,)

    match change:
        case "empty":
            reviews = ()
        case "duplicate":
            reviews = (review, review)
        case "rejected":
            reviews = (replace(review, state="rejected"),)
        case "incomplete":
            evidence = replace(evidence, complete=False)
        case "environment":
            reviews = (replace(review, environment_id=304),)
        case "self":
            reviews = (replace(review, reviewer=case.request.run.actor),)
        case "bot":
            reviews = (replace(review, reviewer=Account(id=2, kind="Bot")),)
        case "unknown":
            reviews = (replace(review, reviewer=Account(id=4, kind="User")),)
        case "bool":
            reviews = (replace(review, reviewer=Account(id=True, kind="User")),)
        case "missing":
            evidence = replace(evidence, request_digest="")

    with pytest.raises(ReleaseAdmissionError):
        authorize(replace(case, evidence=replace(evidence, reviews=reviews)))


@pytest.mark.parametrize("field", ["version_id", "sha256", "key"])
def test_changed_plan_reference_invalidates_review(field: str) -> None:
    case = admission_case()
    pin = replace(case.request.plan, **{field: "different"})
    modified = replace(case.request, plan=pin)

    with pytest.raises(ReleaseAdmissionError):
        authorize(replace(case, request=modified))


def test_another_plan_in_same_run_is_not_approved() -> None:
    case = admission_case()
    operation = uuid7()
    other = replace(
        case.plan,
        operation_id=operation,
        guild_plan=case.plan.guild_plan.replace(
            str(case.plan.operation_id), str(operation)
        ),
    )
    changed = case.service.pin(
        case.request.run,
        case.flow.initial,
        case.flow.binding,
        other,
        reference(f"plans/{operation}.json", other),
    )
    assert record_digest(changed) != case.evidence.request_digest

    with pytest.raises(ReleaseAdmissionError):
        authorize(replace(case, request=changed, plan=other))


@pytest.mark.parametrize("name", ["creator", "github:2", "github:01", "github:1 "])
def test_untrusted_preparer_name_is_not_accepted(name: str) -> None:
    case = admission_case()
    plan = replace(case.plan, prepared_by=name)

    with pytest.raises(ReleaseAdmissionError):
        case.service.pin(
            case.request.run,
            case.flow.initial,
            case.flow.binding,
            plan,
            reference(case.request.plan.key, plan),
        )


@pytest.mark.parametrize("seconds", [-1, 900, 901])
def test_release_clock_enforces_exclusive_deadline(seconds: int) -> None:
    case = admission_case()
    service = replace(case.service, clock=lambda: NOW + timedelta(seconds=seconds))

    with pytest.raises(ReleaseAdmissionError):
        authorize(replace(case, service=service))


def test_policy_change_or_revoked_role_blocks_resume() -> None:
    case = admission_case()
    original = case.service.policy
    decision = authorize(case)

    for settings in (
        replace(original.settings, policy_version="2"),
        replace(original.settings, reviewer_ids=frozenset({3})),
        replace(original.settings, preparer_ids=frozenset({2})),
    ):
        service = replace(case.service, policy=replace(original, settings=settings))

        with pytest.raises(ReleaseAdmissionError):
            service.remaining(
                encode_record(decision),
                case.evidence,
                decision.submitted,
                expected_digest=record_digest(decision),
            )


def test_revocation_and_other_revision_do_not_resume() -> None:
    case = admission_case()
    decision = authorize(case)
    revoked = ReleaseTransitions.revoke(decision.pending, decision.pending.revision)
    other = authorize(case)

    for current in (revoked, other.pending, other.submitted):
        with pytest.raises(ReleaseAdmissionError):
            case.service.remaining(
                encode_record(decision),
                case.evidence,
                current,
                expected_digest=record_digest(decision),
            )


def test_swapped_source_or_payload_cannot_be_approved() -> None:
    case = admission_case(migration=True)
    state = replace(case.flow.initial, active=None)
    plan = replace(case.plan, guild_plan=case.plan.guild_plan + " ")

    with pytest.raises(ReleaseAdmissionError):
        authorize(replace(case, flow=replace(case.flow, initial=state)))

    with pytest.raises(ArchiveReleaseError):
        authorize(replace(case, plan=plan))


def test_nearer_binding_deadline_wins() -> None:
    case = admission_case()
    service = replace(
        case.service,
        clock=lambda: NOW.replace(year=2029, month=12, day=31, hour=23, minute=59),
    )
    request = service.pin(
        case.request.run,
        case.flow.initial,
        case.flow.binding,
        case.plan,
        case.request.plan,
    )
    assert request.expires_at - request.prepared_at == timedelta(minutes=1)


@pytest.mark.parametrize("change", ["time", "operator", "digest", "history"])
def test_resume_requires_current_review(change: str) -> None:
    case = admission_case()
    decision = authorize(case)
    evidence = case.evidence
    service = case.service

    match change:
        case "time":
            service = replace(service, clock=lambda: case.request.expires_at)
        case "operator":
            review = replace(evidence.reviews[0], reviewer=Account(id=3, kind="User"))
            evidence = replace(evidence, reviews=(review,))
        case "digest":
            evidence = replace(evidence, request_digest="b" * 64)
        case "history":
            evidence = replace(evidence, reviews=())

    with pytest.raises(ReleaseAdmissionError):
        service.remaining(
            encode_record(decision),
            evidence,
            decision.submitted,
            expected_digest=record_digest(decision),
        )


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("repository_id", True),
        ("workflow_id", 0),
        ("environment_id", -1),
        ("max_age_seconds", False),
        ("policy_version", ""),
        ("ref", "refs/tags/example"),
        ("commit_sha", "HEAD"),
        ("preparer_ids", frozenset()),
        ("reviewer_ids", frozenset({True})),
    ],
)
def test_invalid_trust_configuration_is_rejected(field: str, value: object) -> None:
    case = admission_case()
    policy = case.service.policy
    settings = replace(policy.settings, **{field: value})

    with pytest.raises(ReleaseAdmissionError):
        replace(policy, settings=settings).check_run(case.request.run)
