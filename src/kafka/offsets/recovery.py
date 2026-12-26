import json
from dataclasses import asdict, dataclass
from hashlib import sha256
from pathlib import Path

from adaptix import ExtraForbid, Retort, name_mapping
from adaptix.load_error import LoadError

from src.kafka.exception import AdmissionError
from src.kafka.offsets.monitor import GroupMonitor, position
from src.kafka.offsets.types import GroupSnapshot, RecoveryPlan


def load_checkpoint(path: Path) -> GroupSnapshot:
    retort = Retort(recipe=[name_mapping(extra_in=ExtraForbid())])

    try:
        snapshot = retort.load(json.loads(path.read_bytes()), GroupSnapshot)
    except LoadError, ValueError, TypeError:
        raise AdmissionError("Invalid group checkpoint") from None

    for index, item in enumerate(snapshot.partitions):
        if item != position(index, item.earliest, item.latest, item.committed):
            raise AdmissionError("Inconsistent checkpoint positions")

    return snapshot


@dataclass(
    slots=True,
    kw_only=True,
)
class OffsetRecovery:
    monitor: GroupMonitor
    checkpoint: GroupSnapshot

    def plan(self, group: str, topic: str, partition: int) -> RecoveryPlan:
        current = self.monitor.snapshot(group, topic)
        saved = self.checkpoint

        if (
            saved.cluster_id != current.cluster_id
            or saved.topic_id != current.topic_id
            or saved.topic != topic
            or saved.group != group
            or len(saved.partitions) != len(current.partitions)
            or not 0 <= partition < len(current.partitions)
        ):
            raise AdmissionError("Checkpoint does not match the requested stream")

        previous = saved.partitions[partition]
        target = previous.committed
        if target is None or previous.lag is None:
            raise AdmissionError("Checkpoint has no valid committed position")

        actual = current.partitions[partition]
        blocked = []

        if actual.committed is not None:
            blocked.append("Existing committed position cannot be overwritten")

        if target < actual.earliest:
            blocked.append(
                f"Unavailable offsets [{target}, {actual.earliest}), source replay required"
            )

        if previous.latest > actual.latest or previous.earliest > actual.earliest:
            blocked.append("Kafka log boundaries regressed")

        if not current.inactive or not self.monitor.groups.inactive(group):
            blocked.append("Consumer group is active or transitioning")

        payload = {
            "operation": "recover-missing-offset-v1",
            "current": asdict(current),
            "checkpoint": asdict(saved),
            "partition": partition,
        }
        digest = sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()

        return RecoveryPlan(
            current=current,
            partition=partition,
            target=target,
            blocked=blocked,
            digest=digest,
        )

    def restore(
        self,
        group: str,
        topic: str,
        partition: int,
        digest: str,
    ) -> GroupSnapshot:
        with self.monitor.manifest.lock():
            plan = self.plan(group, topic, partition)

            if plan.blocked or plan.digest != digest:
                raise AdmissionError("Blocked or stale recovery plan")

            self.monitor.groups.restore(group, topic, partition, plan.target)

            result = self.monitor.snapshot(group, topic)
            restored = result.partitions[partition]

            if (
                result.topic_id != plan.current.topic_id
                or restored.committed != plan.target
                or restored.lag is None
            ):
                raise AdmissionError(
                    "Unconfirmed offset update, inspect group before retry"
                )

            return result
