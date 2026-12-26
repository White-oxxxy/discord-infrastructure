from dataclasses import replace
from unittest.mock import Mock, call

import pytest

from src.kafka.exception import AdmissionError
from src.kafka.topology.configuration import TopicConfigurator
from src.kafka.topology.types import OffsetRange
from tests.factories.kafka import OBSERVED, TOPIC


def test_unchanged_topic_is_not_written(
    configurator: TopicConfigurator, config_adapter: Mock
) -> None:
    plan = configurator.plan("a")

    configurator.apply("a", plan.digest, writers_paused=False, capacity_checked=False)

    config_adapter.update.assert_not_called()


@pytest.mark.parametrize(
    "key", ["retention.bytes", "cleanup.policy", "min.insync.replicas"]
)
def test_protected_change_blocks_entire_topic(
    configurator: TopicConfigurator,
    config_adapter: Mock,
    key: str,
) -> None:
    configurator.topics["a"] = replace(TOPIC, config={key: "1", "retention.ms": "2000"})
    plan = configurator.plan("a")

    assert plan.blocked

    with pytest.raises(AdmissionError):
        configurator.apply("a", plan.digest, writers_paused=True, capacity_checked=True)

    config_adapter.update.assert_not_called()


@pytest.mark.parametrize("key", ["retention.ms", "segment.ms", "segment.bytes"])
@pytest.mark.parametrize("current", ["2000", "-1"])
def test_unread_records_block_reduction(
    admin: Mock,
    config_adapter: Mock,
    configurator: TopicConfigurator,
    key: str,
    current: str,
) -> None:
    configurator.topics["a"] = replace(TOPIC, config={key: "1000"})
    admin.snapshot.return_value = {"a": replace(OBSERVED, config={key: current})}
    config_adapter.offsets.return_value = {0: OffsetRange(earliest=4, latest=5)}

    plan = configurator.plan("a")

    assert plan.reductions == [key]
    assert plan.blocked

    with pytest.raises(AdmissionError):
        configurator.apply("a", plan.digest, writers_paused=True, capacity_checked=True)

    config_adapter.update.assert_not_called()


@pytest.mark.parametrize("offsets", [{}, {0: OffsetRange(earliest=-1, latest=-1)}])
def test_unknown_bounds_block_reduction(
    configurator: TopicConfigurator,
    config_adapter: Mock,
    offsets: dict[int, OffsetRange],
) -> None:
    configurator.topics["a"] = replace(TOPIC, config={"retention.ms": "500"})
    config_adapter.offsets.return_value = offsets

    assert configurator.plan("a").blocked


@pytest.mark.parametrize("value", ["500", "2000"])
def test_explicit_confirmation_required(
    configurator: TopicConfigurator, config_adapter: Mock, value: str
) -> None:
    configurator.topics["a"] = replace(TOPIC, config={"retention.ms": value})
    plan = configurator.plan("a")

    with pytest.raises(AdmissionError):
        configurator.apply(
            "a", plan.digest, writers_paused=False, capacity_checked=False
        )

    config_adapter.update.assert_not_called()


def test_writer_resumed_during_validation(
    configurator: TopicConfigurator, config_adapter: Mock
) -> None:
    configurator.topics["a"] = replace(TOPIC, config={"retention.ms": "500"})
    plan = configurator.plan("a")
    config_adapter.offsets.side_effect = [
        {0: OffsetRange(earliest=0, latest=0)},
        {0: OffsetRange(earliest=0, latest=1)},
    ]

    with pytest.raises(AdmissionError, match="during validation"):
        configurator.apply(
            "a", plan.digest, writers_paused=True, capacity_checked=False
        )

    config_adapter.update.assert_called_once_with("a", plan.changes, validate_only=True)


def test_lost_response_requires_new_plan(
    configurator: TopicConfigurator, config_adapter: Mock, admin: Mock
) -> None:
    configurator.topics["a"] = replace(TOPIC, config={"retention.ms": "2000"})
    plan = configurator.plan("a")
    config_adapter.update.side_effect = [None, TimeoutError()]

    with pytest.raises(TimeoutError):
        configurator.apply(
            "a", plan.digest, writers_paused=False, capacity_checked=True
        )

    admin.snapshot.return_value = {
        "a": replace(OBSERVED, config={"retention.ms": "2000"})
    }

    with pytest.raises(AdmissionError, match="stale"):
        configurator.apply(
            "a", plan.digest, writers_paused=False, capacity_checked=True
        )

    assert not configurator.plan("a").changes
    assert config_adapter.update.call_args_list == [
        call("a", plan.changes, validate_only=True),
        call("a", plan.changes, validate_only=False),
    ]


def test_post_write_verification(
    configurator: TopicConfigurator, config_adapter: Mock
) -> None:
    configurator.topics["a"] = replace(TOPIC, config={"retention.ms": "2000"})
    plan = configurator.plan("a")

    with pytest.raises(AdmissionError, match="Unconfirmed"):
        configurator.apply(
            "a", plan.digest, writers_paused=False, capacity_checked=True
        )

    assert config_adapter.update.call_count == 2
