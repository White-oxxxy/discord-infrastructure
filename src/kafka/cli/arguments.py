from argparse import ArgumentParser, Namespace
from pathlib import Path

from src.kafka.exception import TopologyError


def parse_arguments() -> Namespace:
    parser = ArgumentParser()
    parser.add_argument(
        "command",
        choices=(
            "validate",
            "lag",
            "group-init-plan",
            "group-init",
            "recovery-plan",
            "recover",
            "plan",
            "apply",
            "config-plan",
            "config-apply",
            "import-plan",
            "import",
            "verify",
            "bindings",
            "bootstrap",
            "grants",
            "recovery-grants",
            "release",
        ),
    )
    parser.add_argument("--config", type=Path)
    parser.add_argument("--catalog", type=Path, default=Path("config/kafka"))
    parser.add_argument("--manifest", type=Path)
    parser.add_argument("--initial", action="store_true")
    parser.add_argument("--approve")
    parser.add_argument("--expect", action="append", default=[])
    parser.add_argument("--names", action="store_true")

    parser.add_argument(
        "--scope", choices=("guild", "taskiq", "vector"), default="guild"
    )
    parser.add_argument("--topic")
    parser.add_argument("--group")
    parser.add_argument("--worker", choices=("review", "history"))
    parser.add_argument("--checkpoint", type=Path)
    parser.add_argument("--partition", type=int)
    parser.add_argument("--consumers-stopped", action="store_true")
    parser.add_argument("--new-group", action="store_true")
    parser.add_argument("--writers-paused", action="store_true")
    parser.add_argument("--capacity-checked", action="store_true")
    parser.add_argument("--log-topic")
    parser.add_argument("--local-port", type=int)
    parser.add_argument("--cluster")
    parser.add_argument("--base", type=Path)
    parser.add_argument("--registry")

    args = parser.parse_args()

    if args.initial and args.command not in ("plan", "apply", "import-plan", "import"):
        parser.error("--initial requires a planning, apply or import command")

    if args.expect and args.command != "import":
        parser.error("--expect requires import")

    if args.command == "release" and (not args.base or args.scope != "guild"):
        parser.error("Guild release requires --base and the guild scope")

    if args.command in ("grants", "recovery-grants") and args.scope != "guild":
        parser.error("Guild grants require the guild scope")

    if args.worker and (args.command != "bindings" or args.scope != "taskiq"):
        parser.error("--worker requires bindings --scope taskiq")

    if args.local_port is not None and not args.cluster:
        parser.error("Local Compose requires the expected cluster ID")

    if args.command in ("config-plan", "config-apply") and not args.topic:
        parser.error("Configuration changes require a single --topic")

    if args.command in ("lag", "recovery-plan", "recover"):
        if not args.topic or not args.group:
            parser.error("Expected --topic and --group")
    elif args.topic and args.command not in ("config-plan", "config-apply"):
        parser.error("Unexpected --topic")

    if args.command in ("recovery-plan", "recover") and (
        not args.checkpoint or args.partition is None or args.partition < 0
    ):
        parser.error("Expected --checkpoint and nonnegative --partition")

    if args.command in ("group-init-plan", "group-init"):
        if args.scope != "guild" or not args.group or not args.group.strip():
            parser.error("Group initialization requires --group and the guild scope")

        if args.partition is not None or args.checkpoint is not None:
            parser.error("Group initialization covers all Guild input partitions")

    if args.new_group and args.command != "group-init":
        parser.error("--new-group requires group-init")

    if args.command == "group-init" and not args.new_group:
        parser.error("Confirm the first launch with --new-group")

    if args.command in ("recover", "group-init") and not args.consumers_stopped:
        parser.error("Stop all consumers and confirm with --consumers-stopped")

    if (
        args.command in ("apply", "import", "config-apply", "recover", "group-init")
        and not args.approve
    ):
        parser.error("Pass --approve with the reviewed plan digest")

    return args


def confirmed_topics(values: list[str]) -> dict[str, str]:
    confirmed = {}

    for value in values:
        name, separator, identity = value.partition("=")

        if not name or not separator or not identity or name in confirmed:
            raise TopologyError("Expected distinct --expect name=topic_id pairs")

        confirmed[name] = identity

    return confirmed
