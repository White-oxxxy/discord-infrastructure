from dataclasses import replace

import pytest

from src.kafka.topology.planner import TopicPlanner
from src.kafka.topology.types import ObservedTopic
from tests.factories.kafka import CLUSTER, IDENTITY, OBSERVED, TOPIC


@pytest.mark.parametrize(
    ("expected", "observed", "reason"),
    [
        ({}, {"a": OBSERVED}, "untrusted"),
        ({"a": IDENTITY}, {}, "missing"),
        ({"a": "x"}, {"a": OBSERVED}, "identity"),
        ({"a": IDENTITY}, {"a": replace(OBSERVED, replicas=(2,))}, "replication"),
        ({"a": IDENTITY}, {"a": replace(OBSERVED, partitions=2)}, "partition"),
        ({"a": IDENTITY}, {"a": replace(OBSERVED, config={})}, "retention"),
        ({"old": IDENTITY}, {}, "removed"),
    ],
)
def test_conflicts_block_plan(
    expected: dict[str, str], observed: dict[str, ObservedTopic], reason: str
) -> None:
    plan = TopicPlanner.plan(CLUSTER, {"a": TOPIC}, expected, observed)

    assert reason in plan.blocked[0]
