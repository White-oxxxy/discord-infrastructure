from dataclasses import dataclass
from time import monotonic, sleep

from confluent_kafka import (
    OFFSET_INVALID,
    ConsumerGroupState,
    ConsumerGroupTopicPartitions,
    KafkaError,
    KafkaException,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient

from src.kafka.exception import AdmissionError


@dataclass(
    slots=True,
    kw_only=True,
)
class KafkaGroupAdapter:
    client: AdminClient
    timeout: int

    def committed(self, group: str, topic: str, count: int) -> dict[int, int | None]:
        keys = [TopicPartition(topic, index) for index in range(count)]
        request = ConsumerGroupTopicPartitions(group, keys)
        futures = self.client.list_consumer_group_offsets(
            [request],
            require_stable=True,
            request_timeout=self.timeout,
        )

        try:
            result = futures[group].result(self.timeout)
        except KafkaException as error:
            if error.args[0].code() != KafkaError.GROUP_ID_NOT_FOUND:
                raise
            return dict.fromkeys(range(count))

        positions: dict[int, int | None] = {}

        for item in result.topic_partitions or ():
            if item.error:
                raise KafkaException(item.error)

            if item.topic != topic or item.partition in positions:
                raise AdmissionError("Unexpected group offset response")

            if item.offset < 0 and item.offset != OFFSET_INVALID:
                raise AdmissionError("Unknown group offset")

            positions[item.partition] = (
                None if item.offset == OFFSET_INVALID else item.offset
            )

        if set(positions) != set(range(count)):
            raise AdmissionError("Incomplete group offset response")

        return positions

    def inactive(self, group: str) -> bool:
        deadline = monotonic() + self.timeout
        transient = (
            KafkaError.COORDINATOR_LOAD_IN_PROGRESS,
            KafkaError.COORDINATOR_NOT_AVAILABLE,
            KafkaError.NOT_COORDINATOR,
        )

        while True:
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise AdmissionError("Group coordinator unavailable")

            futures = self.client.describe_consumer_groups(
                [group], request_timeout=remaining
            )

            try:
                result = futures[group].result(remaining)
                break
            except KafkaException as error:
                code = error.args[0].code()

                if code == KafkaError.GROUP_ID_NOT_FOUND:
                    return True

                if code not in transient:
                    raise

                sleep(0.25)

        return not result.members and result.state in (
            ConsumerGroupState.EMPTY,
            ConsumerGroupState.DEAD,
        )

    def restore(self, group: str, topic: str, partition: int, offset: int) -> None:
        key = TopicPartition(topic, partition, offset)
        request = ConsumerGroupTopicPartitions(group, [key])
        futures = self.client.alter_consumer_group_offsets(
            [request],
            request_timeout=self.timeout,
        )
        result = futures[group].result(self.timeout)

        if not result.topic_partitions or len(result.topic_partitions) != 1:
            raise AdmissionError("Unconfirmed offset update")

        item = result.topic_partitions[0]
        if item.error:
            raise KafkaException(item.error)

        if item.topic != topic or item.partition != partition:
            raise AdmissionError("Unexpected partition in offset update")
