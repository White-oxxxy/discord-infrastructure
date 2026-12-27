import json
import re
from argparse import Namespace
from dataclasses import asdict
from pathlib import Path

from src.kafka.admin.adapter import KafkaAdminAdapter
from src.kafka.admin.configuration import KafkaConfigAdapter
from src.kafka.admin.factory import AdminClientFactory
from src.kafka.catalog.factory import CatalogFactory
from src.kafka.catalog.loader import load_config
from src.kafka.catalog.settings import Environment
from src.kafka.cli.arguments import confirmed_topics, parse_arguments
from src.kafka.cli.offsets import inspect_offsets
from src.kafka.exception import TopologyError
from src.kafka.manifest.store import ManifestStore
from src.kafka.release.compose import bootstrap, local_environment, manifest_path
from src.kafka.release.guild import GuildRelease
from src.kafka.release.routes import load_routes
from src.kafka.topology.configuration import TopicConfigurator
from src.kafka.topology.importer import TopicImporter
from src.kafka.topology.provisioner import TopicProvisioner


def publish_release(
    args: Namespace,
    env: Environment,
    provisioner: TopicProvisioner,
) -> None:
    secure = env.admin.security_protocol == "SASL_SSL"

    if secure != bool(args.registry) or (secure and provisioner.manifest.initial):
        raise TopologyError("Check secure provisioning and Registry address")

    release = GuildRelease(
        root=provisioner.manifest.path.parent.resolve(),
        cluster=env.cluster_id,
        registry=args.registry,
        routes=load_routes(args.catalog, set(provisioner.topics)),
    )
    base = release.prepare(args.base, env.admin.bootstrap_servers)
    directory = release.publish(base, bootstrap(provisioner))

    for file in sorted(directory.glob("*.toml")):
        print(f"CONFIG_PATH={file}")


def print_grants(
    catalog: Path,
    env: Environment,
    provisioner: TopicProvisioner,
) -> None:
    provisioner.verify()
    routes = load_routes(catalog, set(provisioner.topics))
    signals = CatalogFactory.create(catalog, env, "taskiq")

    print(env.cluster_id)

    for name in routes.consumer:
        print("consumer", name)

    for name in routes.outbox:
        print("outbox", name)

    for name in signals:
        print("taskiq", name)


def configure_topic(args: Namespace, configurator: TopicConfigurator) -> int:
    if args.command == "config-plan":
        result = configurator.plan(args.topic)
    else:
        result = configurator.apply(
            args.topic,
            args.approve,
            writers_paused=args.writers_paused,
            capacity_checked=args.capacity_checked,
        )

    print(json.dumps(asdict(result), indent=2))
    return 1 if result.blocked else 0


def main() -> int:
    args = parse_arguments()

    env = load_config(Environment, path=args.config)

    if args.local_port is not None:
        env = local_environment(env, args.cluster, args.local_port)

    topics = CatalogFactory.create(
        args.catalog,
        env,
        args.scope,
        log_topic=args.log_topic,
    )

    if args.command == "validate" and args.scope == "guild":
        load_routes(args.catalog, set(topics))

    if args.command == "validate":
        print("\n".join(topics) if args.names else f"Validated {len(topics)} routes")
        return 0

    admin = KafkaAdminAdapter(
        client=AdminClientFactory.create(env.admin),
        cluster_id=env.cluster_id,
        timeout=env.admin.timeout_seconds,
    )

    path = manifest_path(args.manifest, args.scope)
    initialize = args.command in ("bootstrap", "release") and not path.exists()

    if initialize and not re.fullmatch(
        r"127[.]0[.]0[.]1:[0-9]{1,5}", env.admin.bootstrap_servers
    ):
        raise TopologyError("Automatic initialization is limited to local Compose")

    manifest = ManifestStore(path=path, initial=args.initial or initialize)

    if args.command in (
        "lag",
        "group-init-plan",
        "group-init",
        "recovery-plan",
        "recover",
    ):
        return inspect_offsets(args, admin, manifest, topics)

    if args.command in ("config-plan", "config-apply"):
        configurator = TopicConfigurator(
            admin=admin,
            config=KafkaConfigAdapter(client=admin.client, timeout=admin.timeout),
            manifest=manifest,
            topics=topics,
        )

        return configure_topic(args, configurator)

    if args.command in ("import-plan", "import"):
        importer = TopicImporter(admin=admin, topics=topics, manifest=manifest)

        if args.command == "import-plan":
            report = importer.plan()
        else:
            report = importer.apply(args.approve, confirmed_topics(args.expect))

        print(json.dumps(asdict(report), indent=2))
        return 1 if report.blocked else 0

    provisioner = TopicProvisioner(admin=admin, topics=topics, manifest=manifest)

    if args.command == "plan":
        plan = provisioner.plan()
        print(json.dumps(asdict(plan), indent=2))
        return 1 if plan.blocked else 0

    if args.command == "release":
        publish_release(args, env, provisioner)

    elif args.command == "grants":
        print_grants(args.catalog, env, provisioner)

    elif args.command == "bootstrap":
        bootstrap(provisioner)

    elif args.command == "apply":
        provisioner.apply(args.approve)
    elif args.command == "bindings":
        print(provisioner.verify(), end="")
    else:
        provisioner.verify()

    return 0
