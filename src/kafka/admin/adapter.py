from dataclasses import dataclass
from typing import Protocol, runtime_checkable

from confluent_kafka import KafkaError, KafkaException, TopicCollection
from confluent_kafka.admin import AdminClient
from confluent_kafka.admin._config import ConfigResource
from confluent_kafka.admin._resource import ResourceType
from confluent_kafka.admin._topic import TopicDescription
from confluent_kafka.cimpl import NewTopic
from discord_python_common.kafka import topic_id_from_bits

from src.kafka.exception import AdmissionError
from src.kafka.topology.types import ObservedTopic, Topic


@runtime_checkable
class _TopicId(Protocol):
    def get_most_significant_bits(self) -> int: ...

    def get_least_significant_bits(self) -> int: ...


@dataclass(
    slots=True,
    kw_only=True,
)
class KafkaAdminAdapter:
    client: AdminClient
    timeout: int
    cluster_id: str

    def _check_cluster(self) -> None:
        cluster = self.client.describe_cluster(request_timeout=self.timeout).result(
            self.timeout
        )

        if cluster.cluster_id != self.cluster_id:
            raise AdmissionError("Unexpected Kafka cluster")

    def snapshot(self, topics: dict[str, Topic]) -> dict[str, ObservedTopic]:
        self._check_cluster()

        existing = self._describe_topics(topics)
        observed = self._read_configs(existing, topics) if existing else {}

        self._check_cluster()

        return observed

    def _describe_topics(
        self,
        topics: dict[str, Topic],
    ) -> dict[str, TopicDescription]:
        descriptions = self.client.describe_topics(
            TopicCollection(sorted(topics)), request_timeout=self.timeout
        )
        existing = {}

        for name in topics:
            try:
                existing[name] = descriptions[name].result(self.timeout)
            except KafkaException as error:
                if error.args[0].code() != KafkaError.UNKNOWN_TOPIC_OR_PART:
                    raise

        return existing

    def _read_configs(
        self,
        existing: dict[str, TopicDescription],
        topics: dict[str, Topic],
    ) -> dict[str, ObservedTopic]:
        resources = [ConfigResource(ResourceType.TOPIC, name) for name in existing]
        configs = self.client.describe_configs(resources, request_timeout=self.timeout)
        result = {}

        for resource, future in configs.items():
            name = resource.name
            description = existing[name]
            identity = description.topic_id
            config = future.result(self.timeout)

            if not isinstance(identity, _TopicId) or description.name != name:
                raise AdmissionError("Invalid topic identity")

            result[name] = ObservedTopic(
                topic_id=topic_id_from_bits(
                    identity.get_most_significant_bits(),
                    identity.get_least_significant_bits(),
                ),
                partitions=len(description.partitions),
                replicas=tuple(
                    len(partition.replicas) for partition in description.partitions
                ),
                config={key: config[key].value for key in topics[name].config},
            )

        return result

    def create(self, topics: dict[str, Topic]) -> None:
        self._check_cluster()

        requests = [
            NewTopic(
                name,
                num_partitions=topic.partitions,
                replication_factor=topic.replicas,
                config=topic.config,
            )
            for name, topic in topics.items()
        ]

        futures = self.client.create_topics(requests, request_timeout=self.timeout)

        for future in futures.values():
            future.result(self.timeout)
