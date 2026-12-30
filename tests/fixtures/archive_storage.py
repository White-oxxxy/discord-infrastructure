from collections.abc import AsyncIterator, Iterator
from uuid import uuid4

import pytest

from src.archive.s3.adapter import S3ReleaseAdapter
from src.archive.s3.factory import ReleaseClientFactory
from src.archive.s3.objects import ReleaseObjects
from src.archive.s3.settings import ReleaseStorageSettings


@pytest.fixture(scope="session")
def archive_endpoint() -> Iterator[str]:
    from testcontainers.core.container import DockerContainer
    from testcontainers.core.wait_strategies import HttpWaitStrategy

    with (
        DockerContainer("motoserver/moto:5.1.14")
        .with_exposed_ports(5000)
        .waiting_for(HttpWaitStrategy(5000, "/"))
    ) as server:
        yield f"http://{server.get_container_host_ip()}:{server.get_exposed_port(5000)}"


@pytest.fixture
async def storage(archive_endpoint: str) -> AsyncIterator[S3ReleaseAdapter]:
    settings = ReleaseStorageSettings(
        bucket=f"release-{uuid4().hex}",
        endpoint_url=archive_endpoint,
        owner="123456789012",
        region="us-east-1",
        access_key_id="test",
        secret_access_key="test",
    )

    async with ReleaseClientFactory(settings=settings).create() as client:
        await client.create_bucket(Bucket=settings.bucket)
        await client.put_bucket_versioning(
            Bucket=settings.bucket, VersioningConfiguration={"Status": "Enabled"}
        )

        yield S3ReleaseAdapter(objects=ReleaseObjects(client=client, settings=settings))
