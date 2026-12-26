from dataclasses import dataclass, field
from typing import Literal


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class AdminConfig:
    bootstrap_servers: str
    security_protocol: Literal["PLAINTEXT", "SASL_SSL"]
    timeout_seconds: int
    ca_location: str | None = None
    username: str | None = field(default=None, repr=False)
    password: str | None = field(default=None, repr=False)
