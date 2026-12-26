from dataclasses import dataclass
from pathlib import Path

from src.kafka.catalog.loader import load_config
from src.kafka.exception import InvalidCatalogError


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
