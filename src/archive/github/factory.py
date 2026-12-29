from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from aiohttp import ClientSession, ClientTimeout, DummyCookieJar

from src.archive.admission.policy import AdmissionPolicy
from src.archive.github.adapter import GitHubEvidenceAdapter
from src.archive.github.config_validator import GitHubConfigValidator
from src.archive.github.settings import GitHubSettings


class GitHubEvidenceFactory:
    @staticmethod
    @asynccontextmanager
    async def create(
        settings: GitHubSettings, policy: AdmissionPolicy
    ) -> AsyncIterator[GitHubEvidenceAdapter]:
        GitHubConfigValidator.validate(settings)
        base = f"https://api.github.com/repos/{settings.repository}/actions/runs/"

        async with ClientSession(
            base_url=base,
            headers={
                "Accept": "application/vnd.github+json",
                "X-GitHub-Api-Version": "2026-03-10",
                "Authorization": f"Bearer {settings.token}",
            },
            timeout=ClientTimeout(total=settings.timeout_seconds),
            cookie_jar=DummyCookieJar(),
            trust_env=False,
        ) as session:
            yield GitHubEvidenceAdapter(
                session=session,
                policy=policy,
                max_response_bytes=settings.max_response_bytes,
            )
