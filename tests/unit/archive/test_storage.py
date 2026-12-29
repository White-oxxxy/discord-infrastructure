from dataclasses import replace
from io import BytesIO
from unittest.mock import AsyncMock, MagicMock

import pytest
from botocore.exceptions import ClientError
from types_aiobotocore_s3.client import S3Client

from src.archive.exception import ReleaseConflictError
from src.archive.s3.config_validator import ReleaseStorageConfigValidator
from src.archive.s3.exception import ReleaseStorageError, ReleaseUnavailableError
from src.archive.s3.objects import ReleaseObjects
from src.archive.s3.settings import ReleaseStorageSettings

SETTINGS = ReleaseStorageSettings(
    bucket="releases",
    owner="123456789012",
    region="us-east-1",
    endpoint_url="https://storage.example.org",
    access_key_id="test-id",
    secret_access_key="test-key",
    session_token="test-token",
    max_document_bytes=16,
)


@pytest.mark.parametrize(
    "endpoint",
    [
        "http://example.org",
        "https://user@example.org",
        "https://example.org/?key=value",
        "https://example.org/#secret",
        "https://example.org:90000",
        "ftp://localhost",
        "https://example.org/path",
    ],
)
def test_endpoint_is_checked_before_client_creation(endpoint: str) -> None:
    with pytest.raises(ReleaseStorageError):
        ReleaseStorageConfigValidator.validate(replace(SETTINGS, endpoint_url=endpoint))


@pytest.mark.parametrize(
    "field", ["owner", "bucket", "access_key_id", "secret_access_key", "region"]
)
def test_storage_requires_an_explicit_identity(field: str) -> None:
    with pytest.raises(ReleaseStorageError):
        ReleaseStorageConfigValidator.validate(replace(SETTINGS, **{field: ""}))


def test_credentials_not_in_repr() -> None:
    ReleaseStorageConfigValidator.validate(SETTINGS)

    for value in ("test-key", "test-id", "test-token"):
        assert value not in repr(SETTINGS)


@pytest.mark.parametrize("status", [409, 412, 500, 503])
async def test_uncertain_write_requires_reconciliation(status: int) -> None:
    client = AsyncMock(spec=S3Client)
    client.put_object.side_effect = ClientError(
        {"ResponseMetadata": {"HTTPStatusCode": status}}, "PutObject"
    )
    objects = ReleaseObjects(client=client, settings=SETTINGS)
    assert await objects.put("key", b"data", etag='"original"') is None
    client.put_object.assert_awaited_once_with(
        Bucket=SETTINGS.bucket,
        Key="key",
        Body=b"data",
        ExpectedBucketOwner=SETTINGS.owner,
        ContentType="application/json",
        IfMatch='"original"',
    )


async def test_no_retry_or_reconciliation_for_denied_write() -> None:
    client = AsyncMock(spec=S3Client)
    client.put_object.side_effect = ClientError(
        {"ResponseMetadata": {"HTTPStatusCode": 403}}, "PutObject"
    )
    objects = ReleaseObjects(client=client, settings=SETTINGS)

    with pytest.raises(ReleaseUnavailableError):
        await objects.put("key", b"data")

    assert client.put_object.await_args.kwargs["IfNoneMatch"] == "*"
    assert "IfMatch" not in client.put_object.await_args.kwargs
    client.get_object.assert_not_awaited()


@pytest.mark.parametrize(
    "extra",
    [
        {"VersionId": "other"},
        {"VersionId": "null"},
        {"VersionId": ""},
        {"ETag": 'W/"weak"'},
        {"ContentLength": None},
        {"ContentLength": 17},
        {"ContentLength": 2},
        {"ContentLength": 8},
    ],
)
async def test_failed_versioned_read_closes_body(extra: dict[str, object]) -> None:
    client = AsyncMock(spec=S3Client)
    stream = AsyncMock()
    stream.read.side_effect = BytesIO(b"data").read
    client.get_object.return_value = {
        "VersionId": "v1",
        "ETag": '"abc"',
        "ContentLength": 4,
        "Body": stream,
        **extra,
    }
    objects = ReleaseObjects(client=client, settings=SETTINGS)

    with pytest.raises((ReleaseStorageError, ReleaseConflictError)):
        await objects.read("key", "v1")

    stream.__aexit__.assert_awaited_once()
    client.get_object.assert_awaited_once_with(
        Bucket=SETTINGS.bucket,
        Key="key",
        ExpectedBucketOwner=SETTINGS.owner,
        VersionId="v1",
    )


@pytest.mark.parametrize(
    "change",
    [
        {"Prefix": "wrong"},
        {"Name": "wrong"},
        {"IsTruncated": True},
        {"Versions": [{"IsLatest": True, "Key": "key", "VersionId": "null"}]},
        {"DeleteMarkers": [{"Key": "key"}]},
    ],
)
async def test_refuse_uncertain_history(change: dict[str, object]) -> None:
    client = AsyncMock(spec=S3Client)
    client.list_object_versions.return_value = {
        "Prefix": "key",
        "Name": SETTINGS.bucket,
        "IsTruncated": False,
        **change,
    }
    objects = ReleaseObjects(client=client, settings=SETTINGS)

    with pytest.raises((ReleaseStorageError, ReleaseConflictError)):
        await objects.single_version("key")

    client.list_object_versions.assert_awaited_once_with(
        Bucket=SETTINGS.bucket,
        ExpectedBucketOwner=SETTINGS.owner,
        Prefix="key",
        MaxKeys=2,
    )


async def test_wrong_endpoint_stops_before_bucket_access() -> None:
    client = AsyncMock(spec=S3Client)
    client.meta = MagicMock(endpoint_url="https://elsewhere.example.org")
    objects = ReleaseObjects(client=client, settings=SETTINGS)

    with pytest.raises(ReleaseStorageError):
        await objects.check_bucket()

    client.get_bucket_versioning.assert_not_awaited()


async def test_owner_and_versioning_checked_on_every_request() -> None:
    client = AsyncMock(spec=S3Client)
    client.meta = MagicMock(endpoint_url=SETTINGS.endpoint_url)
    client.get_bucket_versioning.side_effect = [{"Status": "Enabled"}, {}]
    objects = ReleaseObjects(client=client, settings=SETTINGS)
    await objects.check_bucket()

    with pytest.raises(ReleaseStorageError):
        await objects.check_bucket()

    assert client.get_bucket_versioning.await_count == 2
    client.get_bucket_versioning.assert_awaited_with(
        Bucket=SETTINGS.bucket, ExpectedBucketOwner=SETTINGS.owner
    )


async def test_reject_oversized_write_without_network() -> None:
    client = AsyncMock(spec=S3Client)
    objects = ReleaseObjects(client=client, settings=SETTINGS)

    with pytest.raises(ReleaseStorageError):
        await objects.put("key", b"x" * 17)

    client.put_object.assert_not_awaited()
