from dataclasses import replace
from pathlib import Path
from shutil import copytree

import pytest

from src.kafka.catalog.factory import CatalogFactory
from src.kafka.catalog.loader import load_config
from src.kafka.catalog.settings import Environment
from src.kafka.exception import InvalidCatalogError

ROOT = Path("config/kafka")


def test_guild_catalog() -> None:
    env = load_config(Environment, path=ROOT / "environments/local.toml")
    topics = CatalogFactory.create(ROOT, env)

    assert len(topics) == 6
    assert (
        topics["discord.collector.directory.v1"].config["retention.ms"] == "1209600000"
    )
    assert (
        topics["discord.guilddirectory.members.v1"].config["retention.ms"]
        == "604800000"
    )


@pytest.mark.parametrize(
    ("file", "addition"),
    [
        ("topics.toml", '"discord.unregistered.v1" = "integration"'),
        ("topics.toml", '"discord.collector.messages.v1" = "missing"'),
        ("events.lock", " "),
    ],
)
def test_untrusted_catalog(tmp_path: Path, file: str, addition: str) -> None:
    root = copytree(ROOT, tmp_path / "catalog")

    with (root / file).open("a") as output:
        output.write(addition)

    env = load_config(Environment, path=root / "environments/local.toml")

    with pytest.raises(InvalidCatalogError):
        CatalogFactory.create(root, env)


def test_invalid_replication() -> None:
    env = load_config(Environment, path=ROOT / "environments/local.toml")

    with pytest.raises(InvalidCatalogError):
        CatalogFactory.create(ROOT, replace(env, min_insync_replicas=2))


def test_secure_admin(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / "secure.toml"
    path.write_text(
        (ROOT / "environments/local.toml").read_text().replace("PLAINTEXT", "SASL_SSL")
        + 'ca_location = "ca.pem"\n'
    )

    monkeypatch.setenv("KAFKA_ADMIN_USERNAME", "admin")
    monkeypatch.delenv("KAFKA_ADMIN_PASSWORD", raising=False)

    with pytest.raises(InvalidCatalogError):
        load_config(Environment, path=path)

    monkeypatch.setenv("KAFKA_ADMIN_PASSWORD", "fake-password")
    config = load_config(Environment, path=path)

    assert config.admin.password == "fake-password"
    assert "fake-password" not in repr(config)


def test_operational_scopes_have_separate_policies() -> None:
    env = load_config(Environment, path=ROOT / "environments/local.toml")
    factory = CatalogFactory(ROOT, env)
    signals = factory.topics("taskiq")
    vector = factory.topics("vector", log_topic="custom.logs.v1")

    assert {name: topic.partitions for name, topic in signals.items()} == {
        "guild.taskiq.reassessment.v1": 1,
        "guild.taskiq.reevaluation.v1": 1,
        "guild.taskiq.member-history.v1": 4,
    }

    assert signals.keys().isdisjoint(factory.topics("guild"))
    assert signals.keys().isdisjoint(vector)
    assert all(topic.config["retention.ms"] == "3600000" for topic in signals.values())
    assert all(topic.config["segment.ms"] == "600000" for topic in signals.values())
    assert all(topic.config["cleanup.policy"] == "delete" for topic in signals.values())
    assert vector["custom.logs.v1"].config["retention.ms"] == "86400000"


def test_taskiq_partitions_are_specific_to_environment() -> None:
    env = load_config(Environment, path=ROOT / "environments/local.toml")
    history = "guild.taskiq.member-history.v1"
    other = replace(env, partitions=2, partition_overrides={history: 8})
    signals = CatalogFactory.create(ROOT, other, "taskiq")

    assert signals[history].partitions == 8
    assert signals["guild.taskiq.reassessment.v1"].partitions == 2


@pytest.mark.parametrize(
    ("before", "after"),
    [
        ("[taskiq.history]", "[taskiq.unknown]"),
        ("discord-guild-taskiq-member-history-v1", "discord-guild-taskiq-review-v1"),
        ("discord-guild-taskiq-review-v1", "*"),
        ("guild.taskiq.reevaluation.v1", "guild.taskiq.reassessment.v1"),
        ("guild.taskiq.reevaluation.v1", "guild.taskiq.member-history.v1"),
        ("guild.taskiq.reassessment.v1", "guild.taskiq.unknown.v1"),
        ('topics = ["guild.taskiq.member-history.v1"]', "topics = []"),
        ('profile = "signals"', 'profile = "logs"'),
    ],
)
def test_invalid_taskiq_route(tmp_path: Path, before: str, after: str) -> None:
    root = copytree(ROOT, tmp_path / "catalog")
    path = root / "topics.toml"
    original = path.read_text()
    assert before in original
    path.write_text(original.replace(before, after))
    env = load_config(Environment, path=root / "environments/local.toml")

    with pytest.raises(InvalidCatalogError):
        CatalogFactory.create(root, env, "taskiq")


@pytest.mark.parametrize(
    "name", ["_schemas", "guild.taskiq.reassessment.v1", "discord.collector.voice.v1"]
)
def test_vector_cannot_reuse_protected_names(name: str) -> None:
    env = load_config(Environment, path=ROOT / "environments/local.toml")

    with pytest.raises(InvalidCatalogError):
        CatalogFactory.create(ROOT, env, "vector", log_topic=name)
