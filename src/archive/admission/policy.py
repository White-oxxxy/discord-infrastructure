from dataclasses import dataclass
from datetime import datetime

from src.archive.admission.config_validator import AdmissionConfigValidator, valid_id
from src.archive.admission.exception import ReleaseAdmissionError
from src.archive.admission.models import (
    Account,
    EnvironmentReview,
    ReviewEvidence,
    ReviewRequest,
    WorkflowRun,
)
from src.archive.admission.settings import AdmissionSettings


def identity(account: Account) -> str:
    if account.kind != "User" or not valid_id(account.id):
        raise ReleaseAdmissionError("Expected a human GitHub account")

    return f"github:{account.id}"


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class AdmissionPolicy:
    settings: AdmissionSettings

    def check_run(self, run: WorkflowRun) -> None:
        settings = self.settings
        AdmissionConfigValidator.validate(settings)
        identity(run.actor)

        if (
            not valid_id(run.run_id)
            or not valid_id(run.attempt)
            or run.attempt != 1
            or not valid_id(run.repository_id)
            or run.repository_id != settings.repository_id
            or not valid_id(run.workflow_id)
            or run.workflow_id != settings.workflow_id
            or run.event != "workflow_dispatch"
            or run.ref != settings.ref
            or run.commit_sha != settings.commit_sha
            or run.actor.id not in settings.preparer_ids
        ):
            raise ReleaseAdmissionError("Untrusted preparation run")

    def check_review(
        self, request: ReviewRequest, evidence: ReviewEvidence, now: datetime
    ) -> EnvironmentReview:
        self.check_run(request.run)
        self.check_run(evidence.run)

        if (
            request.policy_version != self.settings.policy_version
            or request.source != self.settings.source
            or not valid_id(request.environment_id)
            or request.environment_id != self.settings.environment_id
            or request.run != evidence.run
            or evidence.complete is not True
            or len(evidence.reviews) != 1
        ):
            raise ReleaseAdmissionError("Review does not identify a single trusted run")

        if (
            request.prepared_at.utcoffset() is None
            or request.expires_at.utcoffset() is None
            or not request.prepared_at <= now < request.expires_at
            or (now - request.prepared_at).total_seconds()
            >= self.settings.max_age_seconds
        ):
            raise ReleaseAdmissionError("Review request is outside its validity window")

        review = evidence.reviews[0]
        identity(review.reviewer)

        if (
            not valid_id(review.environment_id)
            or review.environment_id != request.environment_id
            or review.state != "approved"
            or review.reviewer.id not in self.settings.reviewer_ids
            or review.reviewer.id == request.run.actor.id
        ):
            raise ReleaseAdmissionError("Independent environment approval required")

        return review
