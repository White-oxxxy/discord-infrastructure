from src.kafka.exception import AdmissionError
from src.kafka.topology.types import (
    ConfigChange,
    ConfigPlan,
    ObservedTopic,
    OffsetRange,
    Topic,
)


class ConfigChangePolicy:
    mutable = frozenset({"retention.ms", "segment.ms", "segment.bytes"})

    @classmethod
    def compare(
        cls,
        desired: Topic,
        actual: ObservedTopic,
    ) -> tuple[dict[str, ConfigChange], list[str], list[str]]:
        blocked = []
        changes = {}
        reductions = []

        if actual.partitions != desired.partitions:
            blocked.append("Partition count differs from the catalog")

        if len(actual.replicas) != desired.partitions or any(
            count != desired.replicas for count in actual.replicas
        ):
            blocked.append("Replication factor differs from the catalog")

        for key, value in desired.config.items():
            current = actual.config.get(key)

            if current == value:
                continue

            if key not in cls.mutable or current is None:
                blocked.append(f"Protected or unavailable setting: {key}")
                continue

            if current != "-1" and not current.isdecimal():
                blocked.append(f"Unexpected Kafka value for {key}")
                continue

            changes[key] = ConfigChange(current=current, desired=value)

            if current == "-1" or int(value) < int(current):
                reductions.append(key)

        return changes, reductions, blocked

    @staticmethod
    def empty(partitions: int, offsets: dict[int, OffsetRange]) -> bool:
        if set(offsets) != set(range(partitions)):
            return False

        return all(
            item.earliest >= 0 and item.latest == item.earliest
            for item in offsets.values()
        )

    @staticmethod
    def require_approval(
        plan: ConfigPlan,
        digest: str,
        *,
        writers_paused: bool,
        capacity_checked: bool,
    ) -> None:
        if plan.blocked or plan.digest != digest:
            raise AdmissionError("Blocked or stale configuration plan")

        if plan.reductions and not writers_paused:
            raise AdmissionError("Stop writers and confirm with --writers-paused")

        if plan.changes.keys() - set(plan.reductions) and not capacity_checked:
            raise AdmissionError("Verify storage capacity and pass --capacity-checked")
