from dataclasses import dataclass


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Resource:
    id: int


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class User(Resource):
    type: str


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Run(Resource):
    repository: Resource
    workflow_id: int
    run_attempt: int
    event: str
    head_branch: str
    head_sha: str
    actor: User
    triggering_actor: User
    status: str
    conclusion: str | None


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class Review:
    state: str
    user: User
    environments: list[Resource]
