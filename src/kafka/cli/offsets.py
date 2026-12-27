import json
from argparse import Namespace
from dataclasses import asdict

from src.kafka.admin.adapter import KafkaAdminAdapter
from src.kafka.admin.configuration import KafkaConfigAdapter
from src.kafka.admin.groups import KafkaGroupAdapter
from src.kafka.manifest.store import ManifestStore
from src.kafka.offsets.initialization import GroupInitializer
from src.kafka.offsets.monitor import GroupMonitor
from src.kafka.offsets.recovery import OffsetRecovery, load_checkpoint
from src.kafka.release.routes import load_routes
from src.kafka.topology.types import Topic


def inspect_offsets(
    args: Namespace,
    admin: KafkaAdminAdapter,
    manifest: ManifestStore,
    topics: dict[str, Topic],
) -> int:
    monitor = GroupMonitor(
        admin=admin,
        offsets=KafkaConfigAdapter(client=admin.client, timeout=admin.timeout),
        groups=KafkaGroupAdapter(client=admin.client, timeout=admin.timeout),
        manifest=manifest,
        topics=topics,
    )

    if args.command == "lag":
        snapshot = monitor.snapshot(args.group, args.topic)
        print(json.dumps(asdict(snapshot), indent=2))
        return 1 if any(item.lag is None for item in snapshot.partitions) else 0

    if args.command in ("group-init-plan", "group-init"):
        routes = load_routes(args.catalog, set(topics))
        initializer = GroupInitializer(monitor=monitor, topics=routes.consumer)

        if args.command == "group-init-plan":
            initial = initializer.plan(args.group)
            print(json.dumps(asdict(initial), indent=2))
            return 1 if initial.blocked else 0

        streams = initializer.initialize(args.group, args.approve)
        print(json.dumps([asdict(stream) for stream in streams], indent=2))
        return 0

    recovery = OffsetRecovery(
        monitor=monitor,
        checkpoint=load_checkpoint(args.checkpoint),
    )

    if args.command == "recovery-plan":
        plan = recovery.plan(args.group, args.topic, args.partition)
        print(json.dumps(asdict(plan), indent=2))
        return 1 if plan.blocked else 0

    result = recovery.restore(args.group, args.topic, args.partition, args.approve)
    print(json.dumps(asdict(result), indent=2))
    return 0
