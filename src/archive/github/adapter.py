import json
import re
from dataclasses import dataclass

from adaptix import Retort
from adaptix.load_error import LoadError
from aiohttp import ClientError, ClientSession

from src.archive.admission.config_validator import valid_id
from src.archive.admission.models import ReviewEvidence, WorkflowRun
from src.archive.admission.policy import AdmissionPolicy
from src.archive.github.exception import GitHubEvidenceError
from src.archive.github.mapper import GitHubEvidenceMapper
from src.archive.github.models import Review, Run

_retort = Retort()


def _unique_fields(pairs: list[tuple[str, object]]) -> dict[str, object]:
    fields = dict(pairs)

    if len(fields) != len(pairs):
        raise GitHubEvidenceError("Duplicate GitHub response field")

    return fields


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class GitHubEvidenceAdapter:
    session: ClientSession
    policy: AdmissionPolicy
    max_response_bytes: int

    async def _read[T](self, path: str, model: type[T]) -> T:
        try:
            async with self.session.get(path, allow_redirects=False) as response:
                if (
                    response.status != 200
                    or response.content_type != "application/json"
                    or "Link" in response.headers
                    or "Content-Range" in response.headers
                ):
                    raise GitHubEvidenceError(
                        f"Unexpected GitHub response (HTTP {response.status})"
                    )

                body = bytearray()

                async for chunk in response.content.iter_chunked(16384):
                    if len(body) + len(chunk) > self.max_response_bytes:
                        raise GitHubEvidenceError("GitHub response exceeds limit")

                    body.extend(chunk)

            data = json.loads(body.decode("utf-8"), object_pairs_hook=_unique_fields)

            return _retort.load(data, model)

        except (ClientError, TimeoutError, OSError):
            raise GitHubEvidenceError("GitHub request failed") from None

        except (LoadError, ValueError, RecursionError, OverflowError):
            raise GitHubEvidenceError("Invalid GitHub response") from None

    async def run(self, run_id: int, *, ref: str) -> WorkflowRun:
        if not valid_id(run_id):
            raise GitHubEvidenceError("Invalid workflow run ID")

        data = await self._read(str(run_id), Run)
        run = GitHubEvidenceMapper.run(data, run_id, ref)
        self.policy.check_run(run)

        return run

    async def evidence(
        self, run_id: int, *, ref: str, pinned_digest: str
    ) -> ReviewEvidence:
        if not re.fullmatch("[0-9a-f]{64}", pinned_digest):
            raise GitHubEvidenceError("Invalid pinned request digest")

        run = await self.run(run_id, ref=ref)
        history = await self._read(f"{run_id}/approvals", list[Review])
        reviews = GitHubEvidenceMapper.reviews(history)

        if run != await self.run(run_id, ref=ref):
            raise GitHubEvidenceError("GitHub run changed during review")

        return ReviewEvidence(
            run=run,
            request_digest=pinned_digest,
            complete=True,
            reviews=reviews,
        )
