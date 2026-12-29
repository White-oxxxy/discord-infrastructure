from pathlib import Path
from unittest.mock import Mock

import pytest

from src.kafka.catalog.factory import CatalogFactory
from src.kafka.catalog.loader import load_config
from src.kafka.catalog.settings import Environment
from src.kafka.manifest.store import ManifestStore
from src.kafka.offsets.monitor import GroupMonitor, position
from src.kafka.offsets.recovery import OffsetRecovery
from src.kafka.offsets.types import GroupSnapshot
from src.kafka.topology.configuration import TopicConfigurator
from src.kafka.topology.importer import TopicImporter
from src.kafka.topology.provisioner import TopicProvisioner
from src.kafka.topology.types import ObservedTopic, OffsetRange
from tests.factories.kafka import CLUSTER, OBSERVED, TOPIC, prepare_topics

type Grants = tuple[CatalogFactory, TopicProvisioner, dict[str, ObservedTopic]]


@pytest.fixture
def admin() -> Mock:
    client = Mock(cluster_id=CLUSTER)
    client.snapshot.return_value = {"a": OBSERVED}
    return client


@pytest.fixture
def grants(tmp_path: Path, admin: Mock) -> Grants:
    root = Path("config/kafka")
    env = load_config(Environment, path=root / "environments/local.toml")
    factory = CatalogFactory(root, env)

    manifest = tmp_path / "manifest"
    guild = factory.topics("guild")
    public = prepare_topics(manifest, guild)
    signals = prepare_topics(tmp_path / "taskiq.manifest", factory.topics("taskiq"))

    admin.snapshot.side_effect = lambda topics: public if topics == guild else signals
    service = TopicProvisioner(
        admin=admin,
        topics=guild,
        manifest=ManifestStore(path=manifest),
    )

    return factory, service, signals


@pytest.fixture
def importer(tmp_path: Path, admin: Mock) -> TopicImporter:
    return TopicImporter(
        admin=admin,
        topics={"a": TOPIC},
        manifest=ManifestStore(path=tmp_path / "manifest", initial=True),
    )


@pytest.fixture
def config_adapter() -> Mock:
    adapter = Mock()
    adapter.offsets.return_value = {0: OffsetRange(earliest=0, latest=0)}
    return adapter


@pytest.fixture
def configurator(
    tmp_path: Path, admin: Mock, config_adapter: Mock
) -> TopicConfigurator:
    manifest = ManifestStore(path=tmp_path / "manifest")
    manifest.save(f"{CLUSTER}\na {OBSERVED.topic_id}\n")

    return TopicConfigurator(
        admin=admin,
        config=config_adapter,
        manifest=manifest,
        topics={"a": TOPIC},
    )


@pytest.fixture
def groups() -> Mock:
    adapter = Mock()
    adapter.committed.return_value = {0: None}
    adapter.inactive.return_value = True
    adapter.absent.return_value = True
    return adapter


@pytest.fixture
def group_monitor(
    admin: Mock, groups: Mock, config_adapter: Mock, configurator: TopicConfigurator
) -> GroupMonitor:
    config_adapter.offsets.return_value = {0: OffsetRange(earliest=0, latest=5)}

    return GroupMonitor(
        admin=admin,
        offsets=config_adapter,
        groups=groups,
        manifest=configurator.manifest,
        topics={"a": TOPIC},
    )


@pytest.fixture
def recovery(group_monitor: GroupMonitor) -> OffsetRecovery:
    return OffsetRecovery(
        monitor=group_monitor,
        checkpoint=GroupSnapshot(
            group="group",
            inactive=True,
            topic="a",
            cluster_id=CLUSTER,
            topic_id=OBSERVED.topic_id,
            partitions=(position(0, 0, 4, 2),),
        ),
    )
