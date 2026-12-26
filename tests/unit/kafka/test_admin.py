from unittest.mock import Mock

import pytest
from confluent_kafka import KafkaError, KafkaException

from src.kafka.admin.adapter import KafkaAdminAdapter
from src.kafka.exception import AdmissionError
from tests.factories.kafka import CLUSTER, TOPIC


def test_unexpected_cluster_blocks_creation() -> None:
    client = Mock()
    client.describe_cluster.return_value.result.return_value.cluster_id = "other"
    adapter = KafkaAdminAdapter(client=client, timeout=1, cluster_id=CLUSTER)

    with pytest.raises(AdmissionError):
        adapter.create({"a": TOPIC})

    client.create_topics.assert_not_called()


@pytest.mark.parametrize("authorized", [True, False])
def test_only_missing_topic_is_eligible_for_creation(authorized: bool) -> None:
    client = Mock()
    client.describe_cluster.return_value.result.return_value.cluster_id = CLUSTER
    code = (
        KafkaError.UNKNOWN_TOPIC_OR_PART
        if authorized
        else KafkaError.TOPIC_AUTHORIZATION_FAILED
    )

    description = Mock()
    description.result.side_effect = KafkaException(KafkaError(code))
    client.describe_topics.return_value = {"a": description}
    adapter = KafkaAdminAdapter(client=client, timeout=1, cluster_id=CLUSTER)

    if authorized:
        assert adapter.snapshot({"a": TOPIC}) == {}
    else:
        with pytest.raises(KafkaException):
            adapter.snapshot({"a": TOPIC})

    client.create_topics.assert_not_called()
