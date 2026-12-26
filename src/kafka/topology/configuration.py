import json
from dataclasses import asdict, dataclass
from hashlib import sha256

from src.kafka.admin.adapter import KafkaAdminAdapter
from src.kafka.admin.configuration import KafkaConfigAdapter
from src.kafka.exception import AdmissionError
from src.kafka.manifest.store import ManifestStore
from src.kafka.topology.config_policy import ConfigChangePolicy
from src.kafka.topology.planner import TopicPlanner
from src.kafka.topology.types import ConfigPlan, OffsetRange, Topic


@dataclass(
    slots=True,
    kw_only=True,
)
class TopicConfigurator:
    admin: KafkaAdminAdapter
    config: KafkaConfigAdapter
    manifest: ManifestStore
    topics: dict[str, Topic]

    def plan(self, name: str) -> ConfigPlan:
        cluster = self.admin.cluster_id
        bindings = self.manifest.read(cluster)

        if name not in bindings or name not in self.topics:
            raise AdmissionError("Expected a bound topic in the selected catalog")

        desired = self.topics[name]
        snapshot = self.admin.snapshot({name: desired})
        actual = snapshot.get(name)

        if actual is None or actual.topic_id != bindings[name]:
            raise AdmissionError("Bound topic missing or identity changed")

        changes, reductions, blocked = ConfigChangePolicy.compare(desired, actual)
        offsets: dict[int, OffsetRange] = {}

        if reductions and not blocked:
            offsets = self.config.offsets(name, actual.partitions)

            if not ConfigChangePolicy.empty(actual.partitions, offsets):
                blocked.append("Reduction requires confirmed empty partitions")

        state = TopicPlanner.digest(cluster, {name: desired}, bindings, snapshot)
        payload = json.dumps(
            {index: asdict(item) for index, item in offsets.items()},
            sort_keys=True,
        )
        digest = sha256(f"config-v1:{state}:{payload}".encode()).hexdigest()

        return ConfigPlan(
            cluster_id=cluster,
            topic=name,
            topic_id=actual.topic_id,
            changes=changes,
            reductions=reductions,
            offsets=offsets,
            blocked=blocked,
            digest=digest,
        )

    def apply(
        self,
        name: str,
        digest: str,
        *,
        writers_paused: bool,
        capacity_checked: bool,
    ) -> ConfigPlan:
        with self.manifest.lock():
            plan = self.plan(name)

            ConfigChangePolicy.require_approval(
                plan,
                digest,
                writers_paused=writers_paused,
                capacity_checked=capacity_checked,
            )

            if not plan.changes:
                return plan

            self.config.update(name, plan.changes, validate_only=True)

            if self.plan(name) != plan:
                raise AdmissionError("Topic changed during validation")

            self.config.update(name, plan.changes, validate_only=False)
            result = self.plan(name)

            if result.blocked or result.changes or result.topic_id != plan.topic_id:
                raise AdmissionError(
                    "Unconfirmed Kafka configuration, inspect a fresh plan"
                )

            return result
