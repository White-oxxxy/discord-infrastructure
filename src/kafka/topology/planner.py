import json
from dataclasses import asdict
from hashlib import sha256

from src.kafka.topology.types import ObservedTopic, Plan, Topic


class TopicPlanner:
    @classmethod
    def plan(
        cls,
        cluster: str,
        topics: dict[str, Topic],
        expected: dict[str, str],
        observed: dict[str, ObservedTopic],
    ) -> Plan:
        removed = sorted(expected.keys() - topics.keys())
        blocked = [f"{name}: removed from catalog" for name in removed]
        create = []

        for name, desired in topics.items():
            actual = observed.get(name)

            if actual is not None:
                blocked.extend(
                    cls._conflicts(name, desired, actual, expected.get(name))
                )
            elif name in expected:
                blocked.append(f"{name}: bound topic missing")
            else:
                create.append(name)

        return Plan(
            create=create,
            blocked=blocked,
            digest=cls.digest(cluster, topics, expected, observed),
        )

    @staticmethod
    def _conflicts(
        name: str,
        desired: Topic,
        actual: ObservedTopic,
        expected_id: str | None,
    ) -> list[str]:
        conflicts = []

        if expected_id is None:
            conflicts.append(f"{name}: untrusted existing ID {actual.topic_id}")
        elif expected_id != actual.topic_id:
            conflicts.append(f"{name}: identity changed")

        if desired.partitions != actual.partitions:
            conflicts.append(f"{name}: partition count changed")

        if any(count != desired.replicas for count in actual.replicas):
            conflicts.append(f"{name}: replication factor changed")

        for key, value in desired.config.items():
            current = actual.config.get(key)

            if value != current:
                conflicts.append(f"{name}: {key} {current} -> {value}")

        return conflicts

    @staticmethod
    def digest(
        cluster: str,
        topics: dict[str, Topic],
        expected: dict[str, str],
        observed: dict[str, ObservedTopic],
    ) -> str:
        payload = {
            "cluster": cluster,
            "topics": {name: asdict(topic) for name, topic in topics.items()},
            "expected": expected,
            "observed": {name: asdict(topic) for name, topic in observed.items()},
        }

        return sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()
