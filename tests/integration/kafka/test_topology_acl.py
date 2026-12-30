import os
from pathlib import Path

import pytest
from confluent_kafka import KafkaError, KafkaException, TopicCollection
from confluent_kafka.cimpl import NewTopic

from src.kafka.admin.factory import AdminClientFactory
from src.kafka.admin.groups import KafkaGroupAdapter
from src.kafka.catalog.factory import CatalogFactory
from src.kafka.catalog.loader import load_config
from src.kafka.catalog.settings import Environment


@pytest.mark.skipif(
    "TEST_TOPOLOGY_ROOT" not in os.environ, reason="Requires isolated secure Kafka"
)
@pytest.mark.parametrize("role", ["reader", "creator", "configurer"])
def test_admin_permissions(role: str, monkeypatch: pytest.MonkeyPatch) -> None:
    root = Path(os.environ["TEST_TOPOLOGY_ROOT"])
    user, password = (root / f"{role}.env").read_text().splitlines()

    monkeypatch.setenv("KAFKA_ADMIN_USERNAME", user.split("=", 1)[1])
    monkeypatch.setenv("KAFKA_ADMIN_PASSWORD", password.split("=", 1)[1])

    env = load_config(Environment, path=root / "admin.toml")
    admin = AdminClientFactory.create(env.admin)
    names = list(CatalogFactory.create(Path("config/kafka"), env))
    names.extend(CatalogFactory.create(Path("config/kafka"), env, "taskiq"))

    allowed = {"DESCRIBE", "DESCRIBE_CONFIGS"}

    if role == "creator":
        allowed.add("CREATE")
    elif role == "configurer":
        allowed.add("ALTER_CONFIGS")

    descriptions = admin.describe_topics(
        TopicCollection(names), include_authorized_operations=True, request_timeout=10
    )

    for name in names:
        description = descriptions[name].result(10)
        assert {
            operation.name for operation in description.authorized_operations
        } == allowed

    outside = "discord.collector.messages.v1"
    denied = [outside] if role == "creator" else [outside, names[0]]

    for name in denied:
        requests = admin.create_topics(
            [NewTopic(name, 1, 1)], validate_only=True, request_timeout=10
        )

        with pytest.raises(KafkaException) as failure:
            requests[name].result(10)

        assert failure.value.args[0].code() == KafkaError.TOPIC_AUTHORIZATION_FAILED


@pytest.mark.skipif(
    "TEST_TOPOLOGY_ROOT" not in os.environ, reason="Requires isolated secure Kafka"
)
@pytest.mark.parametrize("role", ["reader", "recovery"])
def test_group_permissions(role: str, monkeypatch: pytest.MonkeyPatch) -> None:
    root = Path(os.environ["TEST_TOPOLOGY_ROOT"])
    user, password = (root / f"{role}.env").read_text().splitlines()

    monkeypatch.setenv("KAFKA_ADMIN_USERNAME", user.split("=", 1)[1])
    monkeypatch.setenv("KAFKA_ADMIN_PASSWORD", password.split("=", 1)[1])

    env = load_config(Environment, path=root / "admin.toml")
    admin = AdminClientFactory.create(env.admin)
    groups = KafkaGroupAdapter(client=admin, timeout=10)
    group = "discord-guild-directory-v1"
    topic = "discord.collector.directory.v1"

    assert groups.inactive(group)

    if role == "reader":
        with pytest.raises(KafkaException) as failure:
            groups.restore(group, topic, 0, 0)

        assert failure.value.args[0].code() == KafkaError.GROUP_AUTHORIZATION_FAILED
        return

    groups.restore(group, topic, 0, 0)
    assert groups.committed(group, topic, 1) == {0: 0}

    with pytest.raises(KafkaException) as failure:
        groups.restore("outside", topic, 0, 0)

    assert failure.value.args[0].code() == KafkaError.GROUP_AUTHORIZATION_FAILED

    with pytest.raises(KafkaException) as failure:
        groups.restore(group, "discord.guilddirectory.roles.v1", 0, 0)

    assert failure.value.args[0].code() == KafkaError.TOPIC_AUTHORIZATION_FAILED
