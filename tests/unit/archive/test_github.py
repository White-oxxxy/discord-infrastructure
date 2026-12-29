from dataclasses import replace

import pytest

from src.archive.github.config_validator import GitHubConfigValidator
from src.archive.github.exception import GitHubEvidenceError
from src.archive.github.settings import GitHubSettings


@pytest.mark.parametrize(
    "repository",
    ["owner/..", "owner/.", "owner", "/repo", "a/b/c", "owner/project?x", "owner/%2f"],
)
def test_invalid_repository(repository: str) -> None:
    settings = GitHubSettings(repository=repository, token="hidden")

    with pytest.raises(GitHubEvidenceError):
        GitHubConfigValidator.validate(settings)


def test_settings_hide_token() -> None:
    settings = GitHubSettings(repository="owner/project", token="hidden")

    assert settings.token not in repr(settings)

    for invalid in (
        replace(settings, token=""),
        replace(settings, token="hidden\r\n"),
        replace(settings, timeout_seconds=0),
        replace(settings, max_response_bytes=-1),
    ):
        with pytest.raises(GitHubEvidenceError) as error:
            GitHubConfigValidator.validate(invalid)

        assert settings.token not in str(error.value)
