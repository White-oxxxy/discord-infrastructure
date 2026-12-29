from dataclasses import dataclass, field


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ReleaseStorageSettings:
    bucket: str
    owner: str
    endpoint_url: str
    region: str
    access_key_id: str = field(repr=False)
    secret_access_key: str = field(repr=False)
    session_token: str | None = field(default=None, repr=False)
    max_document_bytes: int = 1_048_576
    connect_timeout_seconds: int = 3
    read_timeout_seconds: int = 15
    signature_version: str = "s3v4"
