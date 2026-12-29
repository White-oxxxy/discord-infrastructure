from src.archive.admission.models import Account, EnvironmentReview, WorkflowRun
from src.archive.github.exception import GitHubEvidenceError
from src.archive.github.models import Review, Run, User


def _account(user: User) -> Account:
    return Account(id=user.id, kind=user.type)


class GitHubEvidenceMapper:
    @staticmethod
    def run(data: Run, run_id: int, ref: str) -> WorkflowRun:
        if (
            data.id != run_id
            or data.status != "in_progress"
            or data.conclusion is not None
            or data.triggering_actor != data.actor
            or ref != f"refs/heads/{data.head_branch}"
        ):
            raise GitHubEvidenceError("Unexpected GitHub workflow run")

        return WorkflowRun(
            repository_id=data.repository.id,
            workflow_id=data.workflow_id,
            run_id=data.id,
            attempt=data.run_attempt,
            event=data.event,
            ref=ref,
            commit_sha=data.head_sha,
            actor=_account(data.actor),
        )

    @staticmethod
    def reviews(data: list[Review]) -> tuple[EnvironmentReview, ...]:
        if any(not entry.environments for entry in data):
            raise GitHubEvidenceError("Missing environment in review history")

        return tuple(
            EnvironmentReview(
                environment_id=environment.id,
                reviewer=_account(entry.user),
                state=entry.state,
            )
            for entry in data
            for environment in entry.environments
        )
