from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any
from unittest.mock import patch

import pytest
from aiohttp import ClientSession, web
from aiohttp.test_utils import TestServer

from src.archive.admission.exception import ReleaseAdmissionError
from src.archive.github.adapter import GitHubEvidenceAdapter
from src.archive.github.exception import GitHubEvidenceError
from src.archive.github.factory import GitHubEvidenceFactory
from src.archive.github.settings import GitHubSettings
from tests.factories.admission import admission_case


def run(**changes: object) -> web.Response:
    actor = {"type": "User", "id": 1, "login": "creator"}
    data = {
        "id": 404,
        "repository": {"id": 101},
        "workflow_id": 202,
        "run_attempt": 1,
        "actor": actor,
        "triggering_actor": actor,
        "event": "workflow_dispatch",
        "status": "in_progress",
        "conclusion": None,
        "head_branch": "develop",
        "head_sha": "a" * 40,
        **changes,
    }

    return web.json_response(data)


def review(*ids: int) -> dict[str, object]:
    return {
        "user": {"id": 2, "type": "User", "login": "reviewer"},
        "environments": [{"id": i, "name": "release"} for i in ids],
        "state": "approved",
        "comment": "ok",
    }


@asynccontextmanager
async def github(*responses: web.Response) -> AsyncIterator[GitHubEvidenceAdapter]:
    paths: list[str] = []
    app = web.Application()

    async def handle(request: web.Request) -> web.Response:
        assert request.headers["Authorization"] == "Bearer synthetic"
        assert request.headers["X-GitHub-Api-Version"] == "2026-03-10"
        paths.append(request.path)

        return responses[len(paths) - 1]

    app.router.add_get("/{path:.*}", handle)
    settings = GitHubSettings(
        repository="owner/repo", token="synthetic", max_response_bytes=1024
    )
    base = "/repos/owner/repo/actions/runs/"

    async with TestServer(app) as server:

        def local(*, base_url: str, **kwargs: Any) -> ClientSession:
            assert base_url == "https://api.github.com" + base

            return ClientSession(base_url=server.make_url(base), **kwargs)

        with patch("src.archive.github.factory.ClientSession", local):
            async with GitHubEvidenceFactory.create(
                settings, admission_case().service.policy
            ) as adapter:
                yield adapter

        assert adapter.session.closed
        assert paths == [
            base + path for path in ("404", "404/approvals", "404")[: len(responses)]
        ]


async def test_tag_named_after_branch_is_rejected() -> None:
    async with github(run()) as adapter:
        with pytest.raises(GitHubEvidenceError):
            await adapter.run(404, ref="refs/tags/develop")


async def test_wrong_pinned_digest_prevents_admission() -> None:
    case = admission_case()

    async with github(run(), web.json_response([review(303)]), run()) as adapter:
        evidence = await adapter.evidence(
            404, ref=case.request.run.ref, pinned_digest="0" * 64
        )

    with pytest.raises(ReleaseAdmissionError):
        case.service.authorize(
            case.request, evidence, case.flow.initial, case.flow.binding, case.plan
        )


async def test_review_admits_previously_pinned_request() -> None:
    case = admission_case()

    async with github(run(), web.json_response([review(303)]), run()) as adapter:
        evidence = await adapter.evidence(
            404, ref=case.request.run.ref, pinned_digest=case.evidence.request_digest
        )

    assert evidence == case.evidence
    decision = case.service.authorize(
        case.request, evidence, case.flow.initial, case.flow.binding, case.plan
    )
    assert decision.review == evidence.reviews[0]


@pytest.mark.parametrize(
    "changes",
    [
        {"id": 405},
        {"run_attempt": 2},
        {"repository": {"id": 102}},
        {"workflow_id": True},
        {"triggering_actor": {"id": 2, "type": "User"}},
        {"status": "completed", "conclusion": "cancelled"},
        {
            "actor": {"id": 2, "type": "User"},
            "triggering_actor": {"id": 2, "type": "User"},
        },
        {"head_branch": "main"},
        {"head_sha": "b" * 40},
    ],
)
async def test_run_rechecked_after_history(changes: dict[str, object]) -> None:
    async with github(
        run(), web.json_response([review(303)]), run(**changes)
    ) as adapter:
        with pytest.raises(ReleaseAdmissionError):
            await adapter.evidence(
                404, ref="refs/heads/develop", pinned_digest="a" * 64
            )


@pytest.mark.parametrize(
    "response",
    [
        web.Response(status=302, headers={"Location": "/unexpected"}),
        web.Response(status=403, text="synthetic"),
        web.Response(status=429),
        web.Response(status=503),
        web.json_response(
            [review(303)], headers={"Link": '<https://example.org>; rel="next"'}
        ),
        web.json_response([review(303)], headers={"Content-Range": "items 0-0/2"}),
        web.json_response("x" * 1024),
        web.json_response([review()]),
        web.json_response([{"state": "approved"}]),
        web.Response(body=b"[", content_type="application/json"),
        web.Response(
            body=b'[{"state":"rejected","state":"approved","environments":[{"id":303}],"user":{"id":2,"type":"User"}}]',
            content_type="application/json",
        ),
    ],
)
async def test_unreliable_history_fails_closed(response: web.Response) -> None:
    async with github(run(), response) as adapter:
        with pytest.raises(GitHubEvidenceError) as error:
            await adapter.evidence(
                404, ref="refs/heads/develop", pinned_digest="a" * 64
            )

        assert "synthetic" not in str(error.value)


@pytest.mark.parametrize(
    "history", [[], [review(303), review(304)], [review(303, 304)], [review(304)]]
)
async def test_no_filtering_of_extra_reviews(history: list[dict[str, object]]) -> None:
    case = admission_case()

    async with github(run(), web.json_response(history), run()) as adapter:
        evidence = await adapter.evidence(
            404, ref=case.request.run.ref, pinned_digest=case.evidence.request_digest
        )

    with pytest.raises(ReleaseAdmissionError):
        case.service.authorize(
            case.request, evidence, case.flow.initial, case.flow.binding, case.plan
        )
