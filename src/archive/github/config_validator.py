import re

from src.archive.github.exception import GitHubEvidenceError
from src.archive.github.settings import GitHubSettings


class GitHubConfigValidator:
    @staticmethod
    def validate(settings: GitHubSettings) -> None:
        if (
            not re.fullmatch(r"[a-zA-Z0-9-]+/[a-zA-Z0-9_.-]+", settings.repository)
            or settings.repository.split("/")[1] in (".", "..")
            or not re.fullmatch(r"[!-~]+", settings.token)
            or type(settings.timeout_seconds) is not int
            or settings.timeout_seconds <= 0
            or type(settings.max_response_bytes) is not int
            or settings.max_response_bytes <= 0
        ):
            raise GitHubEvidenceError("Invalid GitHub connection settings")
