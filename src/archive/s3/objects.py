import re
from dataclasses import dataclass
from hashlib import sha256

from aiohttp import ClientError as HTTPError
from botocore.exceptions import BotoCoreError, ClientError
from types_aiobotocore_s3.client import S3Client
from types_aiobotocore_s3.type_defs import (
    GetObjectRequestTypeDef,
    PutObjectRequestTypeDef,
)

from src.archive.exception import ReleaseConflictError
from src.archive.release.models import ObjectRef
from src.archive.s3.exception import (
    ReleaseNotFoundError,
    ReleaseStorageError,
    ReleaseUnavailableError,
)
from src.archive.s3.models import StoredObject
from src.archive.s3.settings import ReleaseStorageSettings


def _version(value: str | None) -> str:
    if not value or value.strip() in ("", "null"):
        raise ReleaseStorageError("Missing S3 object version")

    return value


def _etag(value: str | None) -> str:
    if not value or not re.fullmatch(r'"[!#-~]+"', value):
        raise ReleaseStorageError("Expected a strong S3 ETag")

    return value


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ReleaseObjects:
    client: S3Client
    settings: ReleaseStorageSettings

    async def check_bucket(self) -> None:
        actual = self.client.meta.endpoint_url.rstrip("/")

        if actual != self.settings.endpoint_url.rstrip("/"):
            raise ReleaseStorageError("Wrong release endpoint")

        try:
            response = await self.client.get_bucket_versioning(
                Bucket=self.settings.bucket, ExpectedBucketOwner=self.settings.owner
            )
        except (BotoCoreError, ClientError, HTTPError, OSError):
            raise ReleaseUnavailableError("Cannot verify release bucket") from None

        if response.get("Status") != "Enabled":
            raise ReleaseStorageError("Release bucket versioning is required")

    async def single_version(self, key: str) -> str | None:
        versions = await self._latest_versions(key)

        if len(versions) > 1:
            raise ReleaseConflictError("Release key has prior history")

        return versions[0] if versions else None

    async def confirm_update(self, previous: ObjectRef, current: ObjectRef) -> None:
        versions = await self._latest_versions(current.key)

        if previous.key != current.key or versions != (
            current.version_id,
            previous.version_id,
        ):
            raise ReleaseConflictError("Unexpected intervening state version")

    async def _latest_versions(self, key: str) -> tuple[str, ...]:
        try:
            page = await self.client.list_object_versions(
                Bucket=self.settings.bucket,
                Prefix=key,
                MaxKeys=2,
                ExpectedBucketOwner=self.settings.owner,
            )
        except (BotoCoreError, ClientError, HTTPError, OSError):
            raise ReleaseUnavailableError("Cannot read release history") from None

        versions = page.get("Versions", [])

        if (
            page.get("Name") != self.settings.bucket
            or page.get("Prefix") != key
            or page.get("CommonPrefixes")
            or type(page.get("IsTruncated")) is not bool
            or (page.get("IsTruncated") and len(versions) < 2)
        ):
            raise ReleaseStorageError("Incomplete release history")

        if page.get("DeleteMarkers"):
            raise ReleaseConflictError("Release key has a deletion marker")

        for index, item in enumerate(versions):
            if item.get("Key") != key or item.get("IsLatest") is not (index == 0):
                raise ReleaseConflictError("Unexpected release key history")

        return tuple(_version(item.get("VersionId")) for item in versions)

    async def read(self, key: str, version: str | None = None) -> StoredObject:
        request: GetObjectRequestTypeDef = {
            "Bucket": self.settings.bucket,
            "ExpectedBucketOwner": self.settings.owner,
            "Key": key,
        }
        if version is not None:
            request["VersionId"] = _version(version)

        try:
            response = await self.client.get_object(**request)
            stream = response.get("Body")

            if stream is None:
                raise ReleaseStorageError("Missing release body")

            async with stream:
                actual = _version(response.get("VersionId"))
                etag = _etag(response.get("ETag"))
                length = response.get("ContentLength")

                if version is not None and actual != version:
                    raise ReleaseConflictError("Unexpected release version")

                if length is None or not 0 < length <= self.settings.max_document_bytes:
                    raise ReleaseStorageError("Invalid release body length")

                body = bytearray()

                while chunk := await stream.read(length + 1 - len(body)):
                    body.extend(chunk)
                    if len(body) > length:
                        raise ReleaseStorageError("Oversized release body")

                if len(body) != length:
                    raise ReleaseStorageError("Truncated release body")

        except ClientError as error:
            if error.response.get("Error", {}).get("Code") in (
                "NoSuchKey",
                "NoSuchVersion",
            ):
                raise ReleaseNotFoundError("Release object missing") from None

            raise ReleaseUnavailableError("Cannot read release object") from None

        except (BotoCoreError, HTTPError, OSError):
            raise ReleaseUnavailableError("Cannot read release object") from None

        return StoredObject(
            reference=ObjectRef(
                key=key, version_id=actual, sha256=sha256(body).hexdigest()
            ),
            etag=etag,
            body=bytes(body),
        )

    async def put(
        self, key: str, body: bytes, *, etag: str | None = None
    ) -> str | None:
        if not 0 < len(body) <= self.settings.max_document_bytes:
            raise ReleaseStorageError("Release exceeds size limit")

        request: PutObjectRequestTypeDef = {
            "Bucket": self.settings.bucket,
            "Key": key,
            "Body": body,
            "ExpectedBucketOwner": self.settings.owner,
            "ContentType": "application/json",
        }

        if etag is None:
            request.update(IfNoneMatch="*")
        else:
            request.update(IfMatch=_etag(etag))

        try:
            response = await self.client.put_object(**request)
        except ClientError as error:
            status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)

            if status in (408, 409, 412) or status >= 500:
                return None

            raise ReleaseUnavailableError("Release write rejected") from None

        except (BotoCoreError, HTTPError, OSError):
            return None

        return _version(response.get("VersionId"))
