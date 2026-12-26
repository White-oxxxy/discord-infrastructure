from dataclasses import replace
from pathlib import Path
from unittest.mock import Mock

import pytest

from src.kafka.exception import AdmissionError
from src.kafka.manifest.store import ManifestStore
from src.kafka.topology.provisioner import TopicProvisioner
from tests.factories.kafka import CLUSTER, IDENTITY, OBSERVED, TOPIC


def test_stale_plan_never_writes(tmp_path: Path) -> None:
    admin = Mock(cluster_id=CLUSTER)
    admin.snapshot.return_value = {}
    manifest = tmp_path / "manifest"

    service = TopicProvisioner(
        admin=admin,
        topics={"a": TOPIC},
        manifest=ManifestStore(path=manifest, initial=True),
    )

    plan = service.plan()
    service.topics["a"] = replace(TOPIC, partitions=2)

    with pytest.raises(AdmissionError):
        service.apply(plan.digest)

    admin.create.assert_not_called()
    assert not manifest.exists()


def test_partial_creation_requires_explicit_review(tmp_path: Path) -> None:
    admin = Mock(cluster_id=CLUSTER)
    manifest = tmp_path / "manifest"
    manifest.write_text(f"{CLUSTER}\na {IDENTITY}\n")
    original = manifest.read_bytes()

    service = TopicProvisioner(
        admin=admin,
        topics={"a": TOPIC, "b": TOPIC},
        manifest=ManifestStore(path=manifest),
    )

    admin.snapshot.return_value = {"a": OBSERVED}

    plan = service.plan()
    admin.create.side_effect = TimeoutError()

    with pytest.raises(TimeoutError):
        service.apply(plan.digest)

    admin.snapshot.return_value = {
        "a": OBSERVED,
        "b": replace(OBSERVED, topic_id="c" * 21 + "A"),
    }
    assert service.plan().blocked
    assert manifest.read_bytes() == original


def test_old_id_changed_during_creation(tmp_path: Path) -> None:
    admin = Mock(cluster_id=CLUSTER)
    manifest = tmp_path / "manifest"
    manifest.write_text(f"{CLUSTER}\na {IDENTITY}\n")
    original = manifest.read_bytes()

    service = TopicProvisioner(
        admin=admin,
        topics={"a": TOPIC, "b": TOPIC},
        manifest=ManifestStore(path=manifest),
    )

    admin.snapshot.side_effect = [
        {"a": OBSERVED},
        {"a": OBSERVED},
        {
            "a": replace(OBSERVED, topic_id="d" * 21 + "A"),
            "b": replace(OBSERVED, topic_id="c" * 21 + "A"),
        },
    ]

    with pytest.raises(AdmissionError):
        service.apply(service.plan().digest)

    assert manifest.read_bytes() == original
