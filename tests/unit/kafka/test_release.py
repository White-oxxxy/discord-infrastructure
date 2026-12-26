import tomllib
from pathlib import Path

import pytest

from src.kafka.exception import InvalidCatalogError
from src.kafka.release.guild import GuildRelease
from src.kafka.release.routes import GuildRoutes
from tests.factories.kafka import CLUSTER, IDENTITY


def test_bindings_are_scoped_to_process(tmp_path: Path) -> None:
    release = GuildRelease(
        root=tmp_path,
        cluster=CLUSTER,
        routes=GuildRoutes(
            consumer=("discord.collector.directory.v1",),
            outbox=("discord.guilddirectory.roles.v1",),
        ),
    )
    manifest = (
        f"{CLUSTER}\n"
        f"discord.collector.directory.v1 {IDENTITY}\n"
        f"discord.guilddirectory.roles.v1 {'c' * 21}A\n"
        f"discord.collector.messages.v1 {'d' * 21}A\n"
    )
    base = {"kafka": {"client_id": "guild"}}

    path = release.publish(base, manifest)

    for process, names in (
        ("consumer", release.routes.consumer),
        ("outbox", release.routes.outbox),
    ):
        config = tomllib.loads((path / f"{process}.toml").read_text())
        topology = config["kafka"]["topology"]

        assert topology["cluster_id"] == CLUSTER
        assert (
            tuple(binding["logical_name"] for binding in topology["bindings"]) == names
        )

    assert "topology" not in base["kafka"]
    assert (path / "manifest").read_text() == manifest


@pytest.mark.parametrize(
    "extra", ["[kafka.topology]", 'sasl_password = "test"', 'ssl_ca_location = "test"']
)
def test_secure_release_rejects_preconfigured_client(
    tmp_path: Path, extra: str
) -> None:
    release = GuildRelease(
        root=tmp_path,
        cluster=CLUSTER,
        registry="127.0.0.1:8443",
        routes=GuildRoutes(consumer=("incoming",), outbox=("outgoing",)),
    )
    template = tmp_path / "base.toml"
    settings = 'bootstrap_servers = ["localhost"]\nsecurity_protocol = "PLAINTEXT"\n'
    template.write_text(
        f"[kafka]\n{settings}{extra}\n[taskiq]\n{settings}"
        '[schema_registry]\nurl = "http://localhost"\nauto_register = false\n'
    )

    with pytest.raises(InvalidCatalogError):
        release.prepare(template, "127.0.0.1:19092")
