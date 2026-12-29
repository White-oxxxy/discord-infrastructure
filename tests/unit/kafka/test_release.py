import tomllib
from pathlib import Path
from shutil import copytree

import pytest
import tomli_w

from src.kafka.exception import InvalidCatalogError
from src.kafka.release.guild import GuildRelease
from src.kafka.release.routes import GuildRoutes
from src.kafka.release.secure import prepare_topology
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


def test_secure_topology_preserves_partition_overrides(tmp_path: Path) -> None:
    root = copytree(Path("config/kafka"), tmp_path / "catalog")
    template = root / "environments/local.toml"
    local = tomllib.loads(template.read_text())
    local["partition_overrides"] = local.pop("partition_overrides")
    template.write_text(tomli_w.dumps(local))
    ca = tmp_path / "worker's certificates" / "ca.pem"

    prepare_topology(root, CLUSTER, 19092, ca, tmp_path)

    secure = tomllib.loads((tmp_path / "admin.toml").read_text())
    assert secure["partition_overrides"] == {"guild.taskiq.member-history.v1": 4}
    assert secure["admin"] == {
        "bootstrap_servers": "127.0.0.1:19092",
        "timeout_seconds": 10,
        "security_protocol": "SASL_SSL",
        "ca_location": str(ca),
    }

    assert (tmp_path / "groups").read_text().splitlines() == [
        "discord-guild-taskiq-review-v1",
        "discord-guild-taskiq-member-history-v1",
    ]

    topics = (tmp_path / "topics").read_text().splitlines()
    assert len(set(topics)) == len(topics) == 9
    assert "guild.taskiq.member-history.v1" in topics
