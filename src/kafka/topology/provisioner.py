from dataclasses import dataclass

from src.kafka.admin.adapter import KafkaAdminAdapter
from src.kafka.exception import AdmissionError
from src.kafka.manifest.codec import render_manifest
from src.kafka.manifest.store import ManifestStore
from src.kafka.topology.planner import TopicPlanner
from src.kafka.topology.types import Plan, Topic


@dataclass(
    slots=True,
    kw_only=True,
)
class TopicProvisioner:
    admin: KafkaAdminAdapter
    topics: dict[str, Topic]
    manifest: ManifestStore

    def plan(self) -> Plan:
        expected = self.manifest.read(self.admin.cluster_id)

        return self._plan(expected)

    def verify(self) -> str:
        expected = self.manifest.read(self.admin.cluster_id)
        plan = self._plan(expected)

        if plan.blocked or plan.create:
            raise AdmissionError("Topology mismatch, inspect plan")

        return render_manifest(self.admin.cluster_id, expected)

    def apply(self, digest: str) -> str:
        with self.manifest.lock():
            expected = self.manifest.read(self.admin.cluster_id)
            plan = self._plan(expected)

            if digest != plan.digest or plan.blocked:
                raise AdmissionError("Blocked or stale plan")

            if not plan.create:
                return render_manifest(self.admin.cluster_id, expected)

            self.admin.create({name: self.topics[name] for name in plan.create})

            content = self._verify_creation(expected, plan.create)
            self.manifest.save(content)

            return content

    def _plan(self, expected: dict[str, str]) -> Plan:
        return TopicPlanner.plan(
            cluster=self.admin.cluster_id,
            topics=self.topics,
            expected=expected,
            observed=self.admin.snapshot(self.topics),
        )

    def _verify_creation(
        self,
        expected: dict[str, str],
        created: list[str],
    ) -> str:
        cluster = self.admin.cluster_id
        observed = self.admin.snapshot(self.topics)
        updated = expected.copy()

        for name in created:
            if name not in observed:
                raise AdmissionError("Missing new topic after creation")

            updated[name] = observed[name].topic_id

        result = TopicPlanner.plan(cluster, self.topics, updated, observed)

        if result.blocked or result.create or self.manifest.read(cluster) != expected:
            raise AdmissionError("Topology changed during provisioning")

        return render_manifest(cluster, updated)
