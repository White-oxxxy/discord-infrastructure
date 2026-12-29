import tomllib
from hashlib import sha256
from pathlib import Path

from src.kafka.catalog.loader import load_config
from src.kafka.catalog.settings import Catalog, Environment, Profile, Scope
from src.kafka.catalog.validator import CatalogValidator
from src.kafka.exception import InvalidCatalogError
from src.kafka.topology.types import Topic


class CatalogFactory:
    def __init__(self, root: Path, env: Environment) -> None:
        catalog = load_config(Catalog, path=root / "topics.toml")
        profiles = load_config(dict[str, Profile], path=root / "profiles.toml")

        contracts = (root / "events.lock").read_bytes()

        if sha256(contracts).hexdigest() != catalog.contracts_sha256:
            raise InvalidCatalogError("Unexpected Contracts release")

        routes: set[str] = set(tomllib.loads(contracts.decode())["topics"])
        CatalogValidator.validate(catalog, env, profiles, routes)

        self.catalog = catalog
        self._env = env
        self._profiles = profiles
        self._routes = routes

    @classmethod
    def create(
        cls,
        root: Path,
        env: Environment,
        scope: Scope = "guild",
        *,
        log_topic: str | None = None,
    ) -> dict[str, Topic]:
        return cls(root, env).topics(scope, log_topic=log_topic)

    def topics(
        self,
        scope: Scope,
        *,
        log_topic: str | None = None,
    ) -> dict[str, Topic]:
        selected = self.catalog.topics

        if scope == "taskiq":
            selected = {
                name: route.profile
                for route in self.catalog.taskiq.values()
                for name in route.topics
            }

        elif scope == "vector":
            selected = self.catalog.vector
            if log_topic is not None:
                CatalogValidator.validate_log_name(log_topic, self._routes)
                selected = {log_topic: next(iter(selected.values()))}

        env = self._env
        return {
            name: Topic(
                partitions=env.partition_overrides.get(name, env.partitions),
                replicas=env.replication_factor,
                config=self._settings(self._profiles[profile], env),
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
