import re

from src.kafka.catalog.settings import Catalog, Environment, Profile, TaskiqRoute
from src.kafka.exception import InvalidCatalogError


class CatalogValidator:
    @classmethod
    def validate(
        cls,
        catalog: Catalog,
        env: Environment,
        profiles: dict[str, Profile],
        routes: set[str],
    ) -> None:
        if not re.fullmatch(r"[a-zA-Z0-9_-]{22}", env.cluster_id):
            raise InvalidCatalogError("Invalid cluster ID")

        if (
            not 1 <= env.min_insync_replicas <= env.replication_factor
            or env.partitions < 1
        ):
            raise InvalidCatalogError("Invalid replication or partitions")

        if not catalog.topics.keys() <= routes:
            raise InvalidCatalogError("Unknown contract route")

        cls._validate_signals(catalog.taskiq)

        if len(catalog.vector) != 1:
            raise InvalidCatalogError("Expected one Vector topic")

        cls.validate_log_name(next(iter(catalog.vector)), routes)
        topics = catalog.topics | catalog.vector
        for route in catalog.taskiq.values():
            topics.update(dict.fromkeys(route.topics, route.profile))

        if not catalog.topics or env.partition_overrides.keys() - topics.keys():
            raise InvalidCatalogError("Empty catalog or unknown override")

        for name, profile in topics.items():
            if profile not in profiles:
                raise InvalidCatalogError(f"Unknown profile for {name}")

            policy = profiles[profile]
            count = env.partition_overrides.get(name, env.partitions)

            if (
                policy.segment_bytes is not None
                and not 1 <= policy.segment_bytes <= 2**31 - 1
            ):
                raise InvalidCatalogError(f"Invalid segment size for {name}")

            if count < 1 or not 0 < policy.segment_ms <= policy.retention_ms:
                raise InvalidCatalogError(f"Invalid partitions or retention for {name}")

    @staticmethod
    def _validate_signals(routes: dict[str, TaskiqRoute]) -> None:
        workers = {
            "review": ("review", {"reassessment", "reevaluation"}),
            "history": ("member-history", {"member-history"}),
        }

        if routes.keys() != workers.keys():
            raise InvalidCatalogError("Expected review and history Taskiq routes")

        for role, (group, kinds) in workers.items():
            route = routes[role]
            if route.profile != "signals":
                raise InvalidCatalogError(f"Unexpected Taskiq profile for {role}")

            if route.group_id != f"discord-guild-taskiq-{group}-v1":
                raise InvalidCatalogError(f"Unexpected Taskiq group for {role}")

            expected = {f"guild.taskiq.{kind}.v1" for kind in kinds}

            if set(route.topics) != expected or len(route.topics) != len(expected):
                raise InvalidCatalogError(f"Unexpected Taskiq topics for {role}")

    @staticmethod
    def validate_log_name(name: str, routes: set[str]) -> None:
        if (
            not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,248}", name)
            or name.startswith("guild.taskiq.")
            or name in routes
        ):
            raise InvalidCatalogError("Invalid or conflicting Vector topic")
