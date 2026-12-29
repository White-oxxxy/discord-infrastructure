import re
from urllib.parse import urlsplit

from src.archive.s3.exception import ReleaseStorageError
from src.archive.s3.settings import ReleaseStorageSettings


class ReleaseStorageConfigValidator:
    @staticmethod
    def validate(settings: ReleaseStorageSettings) -> None:
        try:
            url = urlsplit(settings.endpoint_url)
            port = url.port
        except ValueError:
            raise ReleaseStorageError("Invalid S3 endpoint") from None

        if (
            not url.hostname
            or url.username is not None
            or url.query
            or url.fragment
            or url.path not in ("", "/")
            or port == 0
            or (
                url.scheme != "https"
                and not (
                    url.scheme == "http"
                    and url.hostname in ("localhost", "127.0.0.1", "::1")
                )
            )
        ):
            raise ReleaseStorageError("Invalid S3 endpoint")

        if (
            not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", settings.bucket)
            or ".." in settings.bucket
            or not settings.owner.strip()
            or not settings.region.strip()
            or not settings.access_key_id.strip()
            or not settings.secret_access_key.strip()
            or settings.signature_version != "s3v4"
        ):
            raise ReleaseStorageError("Invalid S3 release storage settings")

        for limit in (
            settings.max_document_bytes,
            settings.connect_timeout_seconds,
            settings.read_timeout_seconds,
        ):
            if type(limit) is not int or limit <= 0:
                raise ReleaseStorageError("Invalid S3 release storage limit")
