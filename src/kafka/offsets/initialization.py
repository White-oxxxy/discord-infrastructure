import json
from dataclasses import asdict, dataclass
from hashlib import sha256

from src.kafka.exception import AdmissionError
from src.kafka.offsets.monitor import GroupMonitor
from src.kafka.offsets.types import GroupInitializationPlan, GroupSnapshot


@dataclass(
    slots=True,
    kw_only=True,
)
class GroupInitializer:
    monitor: GroupMonitor
    topics: tuple[str, ...]

    def _inspect(self, group: str) -> tuple[GroupSnapshot, ...]:
        if not self.topics or len(set(self.topics)) != len(self.topics):
            raise AdmissionError("Expected distinct input topics")

        return tuple(self.monitor.snapshot(group, topic) for topic in self.topics)

    def plan(self, group: str) -> GroupInitializationPlan:
        current = self._inspect(group)
        blocked: list[str] = []

        for stream in current:
            for item in stream.partitions:
                key = f"{stream.topic}[{item.partition}]"

                if item.committed is not None:
                    blocked.append(f"{key} already has a committed position")

                if item.earliest != 0:
                    blocked.append(f"{key} is missing the beginning of its history")

        if any(not stream.inactive for stream in current):
            blocked.append("Consumer group is active or transitioning")
        elif not self.monitor.groups.absent(group):
            blocked.append(
                "Consumer group already exists, inspect offsets before recovery"
            )

        payload = {
            "operation": "initialize-guild-inputs-v1",
            "current": [asdict(stream) for stream in current],
            "target": 0,
        }
        digest = sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()

        return GroupInitializationPlan(
            current=current,
            target=0,
            blocked=blocked,
            digest=digest,
        )

    def initialize(self, group: str, digest: str) -> tuple[GroupSnapshot, ...]:
        with self.monitor.manifest.lock():
            plan = self.plan(group)

            if plan.blocked or plan.digest != digest:
                raise AdmissionError("Blocked or stale group initialization plan")

            positions = {
                (stream.topic, item.partition): plan.target
                for stream in plan.current
                for item in stream.partitions
            }
            self.monitor.groups.write_positions(group, positions)

            result = self._inspect(group)
            for before, after in zip(plan.current, result, strict=True):
                if (
                    not after.inactive
                    or after.topic_id != before.topic_id
                    or len(after.partitions) != len(before.partitions)
                    or any(
                        item.committed != plan.target or item.lag is None
                        for item in after.partitions
                    )
                ):
                    raise AdmissionError(
                        "Unconfirmed group initialization, inspect offsets before retry"
                    )

            return result
