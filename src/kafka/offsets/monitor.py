from dataclasses import dataclass

from src.kafka.admin.adapter import KafkaAdminAdapter
from src.kafka.admin.configuration import KafkaConfigAdapter
from src.kafka.admin.groups import KafkaGroupAdapter
from src.kafka.exception import AdmissionError
from src.kafka.manifest.store import ManifestStore
from src.kafka.offsets.types import GroupSnapshot, PartitionPosition, PositionStatus
from src.kafka.topology.types import Topic


def position(
    partition: int,
    earliest: int,
    latest: int,
    committed: int | None,
) -> PartitionPosition:
    if earliest < 0 or latest < earliest or (committed is not None and committed < 0):
        raise AdmissionError("Invalid partition offsets")

    lag = None

    if committed is None:
        status = PositionStatus.MISSING
    elif committed < earliest:
        status = PositionStatus.EXPIRED
    elif committed > latest:
        status = PositionStatus.AHEAD
    else:
        lag = latest - committed
        status = PositionStatus.LAGGING if lag else PositionStatus.CURRENT

    return PartitionPosition(
        partition=partition,
        earliest=earliest,
        latest=latest,
        committed=committed,
        lag=lag,
        status=status,
    )


@dataclass(
    slots=True,
    kw_only=True,
)
class GroupMonitor:
    admin: KafkaAdminAdapter
    offsets: KafkaConfigAdapter
    groups: KafkaGroupAdapter
    manifest: ManifestStore
    topics: dict[str, Topic]

    def snapshot(self, group: str, topic: str) -> GroupSnapshot:
        cluster = self.admin.cluster_id
        bindings = self.manifest.read(cluster)

        if not group.strip() or topic not in bindings or topic not in self.topics:
            raise AdmissionError("Expected group and bound topic")

        selected = {topic: self.topics[topic]}
        before = self.admin.snapshot(selected)
        actual = before.get(topic)

        if actual is None or actual.topic_id != bindings[topic]:
            raise AdmissionError("Unexpected topic identity")

        if actual.partitions != self.topics[topic].partitions:
            raise AdmissionError("Unexpected partition count")

        inactive = self.groups.inactive(group)
        committed = self.groups.committed(group, topic, actual.partitions)
        bounds = self.offsets.offsets(topic, actual.partitions)

        if (
            self.admin.snapshot(selected) != before
            or self.manifest.read(cluster) != bindings
        ):
            raise AdmissionError("Topology changed during offset inspection")

        partitions = tuple(
            position(
                index, bounds[index].earliest, bounds[index].latest, committed[index]
            )
            for index in range(actual.partitions)
        )

        return GroupSnapshot(
            cluster_id=cluster,
            topic_id=actual.topic_id,
            topic=topic,
            group=group,
            inactive=inactive,
            partitions=partitions,
        )
