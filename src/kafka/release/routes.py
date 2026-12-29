from dataclasses import dataclass
from pathlib import Path

import tomli_w

from src.kafka.catalog.loader import load_config
from src.kafka.catalog.settings import TaskiqRoute
from src.kafka.exception import InvalidCatalogError
from src.kafka.manifest.codec import parse_manifest
from src.kafka.topology.provisioner import TopicProvisioner


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class GuildRoutes:
    consumer: tuple[str, ...]
    outbox: tuple[str, ...]


def load_routes(root: Path, available: set[str]) -> GuildRoutes:
    routes = load_config(GuildRoutes, path=root / "guild.toml")

    for names, prefix in (
        (routes.consumer, "discord.collector."),
        (routes.outbox, "discord.guilddirectory."),
    ):
        if not names or len(set(names)) != len(names):
            raise InvalidCatalogError("Expected distinct Guild routes")

        if any(name not in available or not name.startswith(prefix) for name in names):
            raise InvalidCatalogError(f"Unexpected route for {prefix}")

    return routes


def taskiq_bindings(route: TaskiqRoute, provisioner: TopicProvisioner) -> str:
    cluster = provisioner.admin.cluster_id
    identities = parse_manifest(provisioner.verify(), cluster)

    topics = [
        {
            "name": name,
            "topic_id": identities[name],
            "partitions": provisioner.topics[name].partitions,
        }
        for name in route.topics
    ]

    return tomli_w.dumps(
        {
            "cluster_id": cluster,
            "group_id": route.group_id,
            "topics": topics,
        }
    )
