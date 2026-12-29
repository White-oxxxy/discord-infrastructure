from argparse import Namespace

from src.kafka.catalog.factory import CatalogFactory
from src.kafka.manifest.store import ManifestStore
from src.kafka.release.compose import manifest_path
from src.kafka.release.routes import load_routes
from src.kafka.topology.provisioner import TopicProvisioner


def print_grants(
    args: Namespace,
    factory: CatalogFactory,
    guild: TopicProvisioner,
) -> None:
    guild.verify()
    routes = load_routes(args.catalog, set(guild.topics))
    lines = [guild.admin.cluster_id]
    lines.extend(f"consumer {name}" for name in routes.consumer)

    if args.command == "grants":
        signals = TopicProvisioner(
            admin=guild.admin,
            topics=factory.topics("taskiq"),
            manifest=ManifestStore(path=manifest_path(args.manifest, "taskiq")),
        )
        signals.verify()

        lines.extend(f"outbox {name}" for name in routes.outbox)

        for role, route in factory.catalog.taskiq.items():
            lines.extend(f"{role} {name} {route.group_id}" for name in route.topics)

    print("\n".join(lines))
