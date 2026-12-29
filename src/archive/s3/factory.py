from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from typing import cast

from aiobotocore.config import AioConfig
from aiobotocore.session import get_session
from types_aiobotocore_s3.client import S3Client

from src.archive.s3.config_validator import ReleaseStorageConfigValidator
from src.archive.s3.settings import ReleaseStorageSettings


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ReleaseClientFactory:
    settings: ReleaseStorageSettings

    def create(self) -> AbstractAsyncContextManager[S3Client]:
        settings = self.settings
        ReleaseStorageConfigValidator.validate(settings)
        config = AioConfig(
            signature_version=settings.signature_version,
            connect_timeout=settings.connect_timeout_seconds,
            read_timeout=settings.read_timeout_seconds,
            retries={"mode": "standard", "total_max_attempts": 1},
        )
        client = get_session().create_client(
            "s3",
            endpoint_url=settings.endpoint_url,
            region_name=settings.region,
            aws_access_key_id=settings.access_key_id,
            aws_secret_access_key=settings.secret_access_key,
            aws_session_token=settings.session_token,
            config=config,
        )

        return cast(AbstractAsyncContextManager[S3Client], client)
