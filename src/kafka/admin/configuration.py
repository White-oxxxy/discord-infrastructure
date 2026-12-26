from dataclasses import dataclass

from confluent_kafka import TopicPartition
from confluent_kafka.admin import AdminClient
from confluent_kafka.admin._config import AlterConfigOpType, ConfigEntry, ConfigResource
from confluent_kafka.admin._listoffsets import OffsetSpec
from confluent_kafka.admin._resource import ResourceType

from src.kafka.exception import AdmissionError
from src.kafka.topology.types import ConfigChange, OffsetRange


@dataclass(
    slots=True,
    kw_only=True,
)
class KafkaConfigAdapter:
    client: AdminClient
    timeout: int

    def offsets(self, name: str, partitions: int) -> dict[int, OffsetRange]:
        keys = [TopicPartition(name, index) for index in range(partitions)]
        earliest = self._positions(keys, OffsetSpec.earliest())
        latest = self._positions(keys, OffsetSpec.latest())

        return {
            key.partition: OffsetRange(
                earliest=earliest[key],
                latest=latest[key],
            )
            for key in keys
        }

    def _positions(
        self,
        keys: list[TopicPartition],
        position: OffsetSpec | None,
    ) -> dict[TopicPartition, int]:
        if position is None:
            raise AdmissionError("Missing Kafka offset specification")

        futures = self.client.list_offsets(
            {key: position for key in keys},
            request_timeout=self.timeout,
        )

        return {key: futures[key].result(self.timeout).offset for key in keys}

    def update(
        self,
        name: str,
        changes: dict[str, ConfigChange],
        *,
        validate_only: bool,
    ) -> None:
        resource = ConfigResource(ResourceType.TOPIC, name)

        for key, change in changes.items():
            resource.add_incremental_config(
                ConfigEntry(
                    key,
                    change.desired,
                    incremental_operation=AlterConfigOpType.SET,
                )
            )

        futures = self.client.incremental_alter_configs(
            [resource],
            validate_only=validate_only,
            request_timeout=self.timeout,
        )
        futures[resource].result(self.timeout)
