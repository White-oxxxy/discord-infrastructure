from dataclasses import replace
from unittest.mock import Mock

import pytest

from src.kafka.cli.arguments import confirmed_topics
from src.kafka.exception import AdmissionError, TopologyError
from src.kafka.topology.importer import TopicImporter
from src.kafka.topology.planner import TopicPlanner
from tests.factories.kafka import CLUSTER, IDENTITY, OBSERVED, TOPIC

OTHER = "c" * 21 + "A"


def test_partial_import_never_creates_missing_topics(
    importer: TopicImporter, admin: Mock
) -> None:
    importer.topics["b"] = TOPIC
    plan = importer.plan()

    assert plan.missing == ["b"]
    assert plan.additions == {"a": IDENTITY}
    assert not importer.manifest.path.exists()

    importer.apply(plan.digest, {"a": IDENTITY})

    assert importer.manifest.path.read_text() == f"{CLUSTER}\na {IDENTITY}\n"
    admin.create.assert_not_called()


@pytest.mark.parametrize(
    "confirmations", [{}, {"a": OTHER}, {"a": IDENTITY, "b": OTHER}]
)
def test_requires_exact_confirmation(
    importer: TopicImporter, confirmations: dict[str, str]
) -> None:
    plan = importer.plan()

    with pytest.raises(AdmissionError):
        importer.apply(plan.digest, confirmations)

    assert not importer.manifest.path.exists()


@pytest.mark.parametrize("values", [["a"], ["=x"], ["a="], ["a=x", "a=y"]])
def test_invalid_confirmations(values: list[str]) -> None:
    with pytest.raises(TopologyError):
        confirmed_topics(values)


def test_import_rejects_normal_plan(importer: TopicImporter, admin: Mock) -> None:
    plan = TopicPlanner.plan(CLUSTER, importer.topics, {}, admin.snapshot.return_value)

    with pytest.raises(AdmissionError):
        importer.apply(plan.digest, {"a": IDENTITY})


def test_change_after_review(importer: TopicImporter, admin: Mock) -> None:
    plan = importer.plan()
    admin.snapshot.return_value = {
        "a": replace(OBSERVED, config={"retention.ms": "900"})
    }

    with pytest.raises(AdmissionError):
        importer.apply(plan.digest, plan.additions)

    assert not importer.manifest.path.exists()


def test_recreation_during_import(importer: TopicImporter, admin: Mock) -> None:
    plan = importer.plan()
    admin.snapshot.side_effect = [
        {"a": OBSERVED},
        {"a": replace(OBSERVED, topic_id=OTHER)},
    ]

    with pytest.raises(AdmissionError, match="metadata changed"):
        importer.apply(plan.digest, plan.additions)

    assert not importer.manifest.path.exists()


@pytest.mark.parametrize("missing", [False, True])
def test_existing_identity_cannot_be_replaced(
    importer: TopicImporter, admin: Mock, missing: bool
) -> None:
    importer.manifest = replace(importer.manifest, initial=False)
    original = f"{CLUSTER}\na {OTHER}\n"
    importer.manifest.path.write_text(original)

    if missing:
        admin.snapshot.return_value = {}

    plan = importer.plan()
    assert plan.blocked

    with pytest.raises(AdmissionError):
        importer.apply(plan.digest, plan.additions)

    assert importer.manifest.path.read_text() == original


def test_extend_then_repeat_without_rewriting(
    importer: TopicImporter, admin: Mock
) -> None:
    importer.manifest = replace(importer.manifest, initial=False)
    importer.manifest.path.write_text(f"{CLUSTER}\nz {OTHER}\n")
    importer.topics["z"] = TOPIC
    admin.snapshot.return_value["z"] = replace(OBSERVED, topic_id=OTHER)

    plan = importer.plan()
    importer.apply(plan.digest, {"a": IDENTITY})

    assert importer.manifest.path.read_text() == f"{CLUSTER}\nz {OTHER}\na {IDENTITY}\n"
    inode = importer.manifest.path.stat().st_ino
    repeat = importer.plan()

    assert not repeat.additions
    importer.apply(repeat.digest, {})
    assert importer.manifest.path.stat().st_ino == inode
