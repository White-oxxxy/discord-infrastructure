import tomllib
from hashlib import sha256
from pathlib import Path

from src.kafka.catalog.loader import load_config
from src.kafka.catalog.settings import Catalog, Environment, Profile, Scope
from src.kafka.catalog.validator import CatalogValidator
from src.kafka.exception import InvalidCatalogError
from src.kafka.topology.types import Topic


class CatalogFactory:
    @staticmethod
    def create(
        root: Path,
        env: Environment,
        scope: Scope = "guild",
        *,
        log_topic: str | None = None,
    ) -> dict[str, Topic]:
        catalog = load_config(Catalog, path=root / "topics.toml")
        profiles = load_config(dict[str, Profile], path=root / "profiles.toml")

        contracts = (root / "events.lock").read_bytes()

        if sha256(contracts).hexdigest() != catalog.contracts_sha256:
            raise InvalidCatalogError("Unexpected Contracts release")

        routes = tomllib.loads(contracts.decode())["topics"]

        CatalogValidator.validate(catalog, env, profiles, set(routes))

        selected = catalog.topics

        if scope == "taskiq":
            selected = catalog.taskiq
        elif scope == "vector":
            selected = catalog.vector
            if log_topic is not None:
                CatalogValidator.validate_log_name(log_topic, set(routes))
                selected = {log_topic: next(iter(catalog.vector.values()))}

        return {
            name: Topic(
                partitions=env.partition_overrides.get(name, env.partitions),
                replicas=env.replication_factor,
                config=CatalogFactory._settings(profiles[profile], env),
            )
            for name, profile in selected.items()
        }

    @staticmethod
    def _settings(profile: Profile, env: Environment) -> dict[str, str]:
        settings = {
            "cleanup.policy": profile.cleanup_policy,
            "retention.ms": str(profile.retention_ms),
            "retention.bytes": "-1",
            "segment.ms": str(profile.segment_ms),
            "min.insync.replicas": str(env.min_insync_replicas),
        }

        if profile.segment_bytes is not None:
            settings["segment.bytes"] = str(profile.segment_bytes)

        return settings
