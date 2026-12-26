from dataclasses import dataclass
from hashlib import sha256

from src.kafka.admin.adapter import KafkaAdminAdapter
from src.kafka.exception import AdmissionError
from src.kafka.manifest.codec import render_manifest, validate_bindings
from src.kafka.manifest.store import ManifestStore
from src.kafka.topology.planner import TopicPlanner
from src.kafka.topology.types import ImportPlan, ObservedTopic, Topic


@dataclass(
    slots=True,
    kw_only=True,
)
class TopicImporter:
    admin: KafkaAdminAdapter
    topics: dict[str, Topic]
    manifest: ManifestStore

    def plan(self) -> ImportPlan:
        expected = self.manifest.read(self.admin.cluster_id)

        return self._plan(expected)

    def apply(
        self,
        digest: str,
        confirmed: dict[str, str],
    ) -> ImportPlan:
        with self.manifest.lock():
            expected = self.manifest.read(self.admin.cluster_id)
            plan = self._plan(expected)

            if plan.blocked or plan.digest != digest:
                raise AdmissionError("Blocked or stale import plan")

            if confirmed != plan.additions:
                raise AdmissionError(
                    "Confirm every new topic with --expect name=topic_id"
                )

            if not plan.additions:
                return plan

            content = render_manifest(self.admin.cluster_id, expected | plan.additions)

            if self.admin.snapshot(self.topics) != plan.observed:
                raise AdmissionError("Kafka metadata changed during import")

            if self.manifest.read(self.admin.cluster_id) != expected:
                raise AdmissionError("Manifest changed during import")

            self.manifest.save(content)

            return plan

    def _plan(self, expected: dict[str, str]) -> ImportPlan:
        cluster = self.admin.cluster_id
        observed = self.admin.snapshot(self.topics)
        blocked = self._identity_conflicts(expected, observed)

        additions = {
            name: observed[name].topic_id
            for name in self.topics
            if name in observed and name not in expected
        }
        merged = expected | additions

        if merged:
            validate_bindings(cluster, merged)
        else:
            blocked.append("No existing topics to import")

        comparison = TopicPlanner.plan(cluster, self.topics, merged, observed)
        snapshot = TopicPlanner.digest(cluster, self.topics, expected, observed)
        target = self.manifest.path.absolute()
        digest = sha256(f"import-v1:{snapshot}:{target}".encode()).hexdigest()

        return ImportPlan(
            cluster_id=cluster,
            additions=additions,
            observed=observed,
            missing=comparison.create,
            drift=comparison.blocked if not blocked else [],
            blocked=blocked,
            digest=digest,
        )

    @staticmethod
    def _identity_conflicts(
        expected: dict[str, str],
        observed: dict[str, ObservedTopic],
    ) -> list[str]:
        conflicts = []

        for name, identity in expected.items():
            if name not in observed:
                conflicts.append(f"{name}: bound topic missing or removed from catalog")
            elif observed[name].topic_id != identity:
                conflicts.append(f"{name}: identity changed")

        return conflicts
