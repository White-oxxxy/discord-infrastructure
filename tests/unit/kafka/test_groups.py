from unittest.mock import Mock

import pytest
from confluent_kafka import (
    ConsumerGroupState,
    ConsumerGroupTopicPartitions,
    KafkaError,
    KafkaException,
    TopicPartition,
)

from src.kafka.admin.groups import KafkaGroupAdapter
from src.kafka.exception import AdmissionError


@pytest.mark.parametrize(
    "code",
    [
        KafkaError.NOT_COORDINATOR,
        KafkaError.COORDINATOR_LOAD_IN_PROGRESS,
        KafkaError.COORDINATOR_NOT_AVAILABLE,
    ],
)
def test_coordinator_retry(code: int, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("src.kafka.admin.groups.sleep", Mock())
    client = Mock()
    response = Mock()
    response.result.side_effect = [
        KafkaException(KafkaError(code)),
        Mock(members=[], state=ConsumerGroupState.EMPTY),
    ]
    client.describe_consumer_groups.return_value = {"group": response}
    adapter = KafkaGroupAdapter(client=client, timeout=1)

    assert adapter.inactive("group")
    assert client.describe_consumer_groups.call_count == 2


def test_access_failure_is_not_missing() -> None:
    client = Mock()
    response = Mock()
    response.result.side_effect = KafkaException(
        KafkaError(KafkaError.GROUP_AUTHORIZATION_FAILED)
    )
    client.describe_consumer_groups.return_value = {"group": response}
    adapter = KafkaGroupAdapter(client=client, timeout=1)

    with pytest.raises(KafkaException):
        adapter.inactive("group")

    client.describe_consumer_groups.assert_called_once()


@pytest.mark.parametrize(
    ("state", "inactive", "absent"),
    [
        (ConsumerGroupState.EMPTY, True, False),
        (ConsumerGroupState.DEAD, True, True),
        (ConsumerGroupState.STABLE, False, False),
        (ConsumerGroupState.PREPARING_REBALANCING, False, False),
    ],
)
def test_group_exists_without_active_consumers(
    state: ConsumerGroupState, inactive: bool, absent: bool
) -> None:
    client = Mock()
    request = Mock()
    request.result.return_value = Mock(members=[], state=state)
    client.describe_consumer_groups.return_value = {"group": request}
    adapter = KafkaGroupAdapter(client=client, timeout=1)

    assert adapter.inactive("group") == inactive
    assert adapter.absent("group") == absent


@pytest.mark.parametrize(
    "result",
    [
        ConsumerGroupTopicPartitions(
            "other", [TopicPartition("a", 0), TopicPartition("b", 0)]
        ),
        ConsumerGroupTopicPartitions("group", [TopicPartition("a", 0)]),
        ConsumerGroupTopicPartitions(
            "group", [TopicPartition("a", 0), TopicPartition("a", 0)]
        ),
        ConsumerGroupTopicPartitions(
            "group", [TopicPartition("a", 0), TopicPartition("b", 1)]
        ),
    ],
)
def test_partial_or_unexpected_response_cannot_confirm_group_write(
    result: ConsumerGroupTopicPartitions,
) -> None:
    client = Mock()
    request = Mock()
    request.result.return_value = result
    client.alter_consumer_group_offsets.return_value = {"group": request}
    adapter = KafkaGroupAdapter(client=client, timeout=1)

    with pytest.raises(AdmissionError):
        adapter.write_positions("group", {("a", 0): 0, ("b", 0): 0})

    client.alter_consumer_group_offsets.assert_called_once()
