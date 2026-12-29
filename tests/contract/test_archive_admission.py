from dataclasses import replace
from hashlib import sha256

import pytest

from src.archive.admission.exception import ReleaseAdmissionError
from src.archive.admission.models import ReleaseDecision, ReviewRequest
from src.archive.admission.request import decode_record, encode_record, record_digest
from tests.factories.admission import admission_case


@pytest.mark.parametrize("migration", [False, True])
def test_pinned_request_and_decision_preserve_exact_steps(migration: bool) -> None:
    case = admission_case(migration=migration)
    request = decode_record(
        encode_record(case.request),
        ReviewRequest,
        expected_digest=case.evidence.request_digest,
    )
    decision = case.service.authorize(
        request, case.evidence, case.flow.initial, case.flow.binding, case.plan
    )

    assert request == case.request
    raw = encode_record(decision)
    loaded = decode_record(
        raw, ReleaseDecision, expected_digest=record_digest(decision)
    )
    assert loaded == decision
    assert encode_record(loaded) == raw


@pytest.mark.parametrize(
    ("old", "new"),
    [
        (b'"format_version":1', b'"format_version":2'),
        (b'"kind":"review_request"', b'"kind":"release_decision"'),
        (b'"run_id":404', b'"run_id":401,"run_id":404'),
        (b'"attempt":1', b'"attempt":true'),
        (b'"actor":{', b'"actor":{"login":"untrusted",'),
        (b'"environment_id":303', b'"environment_id":"303"'),
    ],
)
def test_invalid_request_rejected_even_with_matching_digest(
    old: bytes, new: bytes
) -> None:
    raw = encode_record(admission_case().request)
    changed = raw.replace(old, new, 1)
    assert changed != raw

    with pytest.raises(ReleaseAdmissionError):
        decode_record(
            changed, ReviewRequest, expected_digest=sha256(changed).hexdigest()
        )


def test_altered_decision_cannot_resume_from_original_source() -> None:
    case = admission_case()
    decision = case.service.authorize(
        case.request, case.evidence, case.flow.initial, case.flow.binding, case.plan
    )
    assert decision.approved.approval is not None
    operator = replace(decision.approved.approval, operator="github:3")
    forged = replace(decision, approved=replace(decision.approved, approval=operator))

    with pytest.raises(ReleaseAdmissionError):
        case.service.remaining(
            encode_record(forged),
            case.evidence,
            case.flow.initial,
            expected_digest=record_digest(decision),
        )
