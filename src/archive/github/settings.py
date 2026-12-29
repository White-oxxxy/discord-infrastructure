from dataclasses import dataclass, field


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class GitHubSettings:
    repository: str
    token: str = field(repr=False)
    timeout_seconds: int = 10
    max_response_bytes: int = 1_048_576
