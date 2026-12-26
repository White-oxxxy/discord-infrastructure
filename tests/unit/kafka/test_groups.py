from unittest.mock import Mock

import pytest
from confluent_kafka import ConsumerGroupState, KafkaError, KafkaException

from src.kafka.admin.groups import KafkaGroupAdapter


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
