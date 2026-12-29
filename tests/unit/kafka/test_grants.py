import sys
import tomllib
from argparse import Namespace
from dataclasses import replace
from pathlib import Path

import pytest

from src.kafka.cli.arguments import parse_arguments
from src.kafka.cli.grants import print_grants
from src.kafka.exception import AdmissionError
from src.kafka.manifest.store import ManifestStore
from src.kafka.release.routes import taskiq_bindings
from src.kafka.topology.provisioner import TopicProvisioner
from tests.fixtures.kafka import Grants


def test_grants_separate_workers(
    grants: Grants, capsys: pytest.CaptureFixture[str]
) -> None:
    factory, guild, _ = grants
    args = Namespace(
        command="grants", catalog=Path("config/kafka"), manifest=guild.manifest.path
    )

    print_grants(args, factory, guild)

    lines = capsys.readouterr().out.splitlines()
    assert lines[0] == guild.admin.cluster_id
    assert lines[-3:] == [
        "review guild.taskiq.reassessment.v1 discord-guild-taskiq-review-v1",
        "review guild.taskiq.reevaluation.v1 discord-guild-taskiq-review-v1",
        "history guild.taskiq.member-history.v1 discord-guild-taskiq-member-history-v1",
    ]


def test_incomplete_taskiq_blocks_application_grants_only(
    grants: Grants, capsys: pytest.CaptureFixture[str]
) -> None:
    factory, guild, signals = grants
    signals.pop("guild.taskiq.member-history.v1")
    args = Namespace(
        command="grants", catalog=Path("config/kafka"), manifest=guild.manifest.path
    )

    with pytest.raises(AdmissionError):
        print_grants(args, factory, guild)

    assert capsys.readouterr().out == ""

    args.command = "recovery-grants"
    print_grants(args, factory, guild)

    assert capsys.readouterr().out.splitlines() == [
        guild.admin.cluster_id,
        "consumer discord.collector.directory.v1",
        "consumer discord.collector.coverage.v1",
    ]


@pytest.mark.parametrize("command", ["grants", "recovery-grants"])
def test_grants_require_guild_scope(
    monkeypatch: pytest.MonkeyPatch, command: str
) -> None:
    monkeypatch.setattr(sys, "argv", ["kafka", command, "--scope", "taskiq"])

    with pytest.raises(SystemExit) as failure:
        parse_arguments()

    assert failure.value.code == 2


@pytest.mark.parametrize("role", ["review", "history"])
def test_taskiq_bindings_only_include_verified_route(grants: Grants, role: str) -> None:
    factory, guild, signals = grants
    route = factory.catalog.taskiq[role]
    provisioner = TopicProvisioner(
        admin=guild.admin,
        topics=factory.topics("taskiq"),
        manifest=ManifestStore(path=guild.manifest.path.with_name("taskiq.manifest")),
    )

    result = tomllib.loads(taskiq_bindings(route, provisioner))

    assert result == {
        "cluster_id": guild.admin.cluster_id,
        "group_id": route.group_id,
        "topics": [
            {
                "name": name,
                "topic_id": signals[name].topic_id,
                "partitions": signals[name].partitions,
            }
            for name in route.topics
        ],
    }

    name = route.topics[0]
    signals[name] = replace(signals[name], partitions=8)

    with pytest.raises(AdmissionError):
        taskiq_bindings(route, provisioner)


@pytest.mark.parametrize(
    "args",
    [
        ["bindings", "--worker", "review"],
        ["bindings", "--scope", "taskiq", "--worker", "unknown"],
        ["apply", "--scope", "taskiq", "--worker", "history", "--approve", "id"],
    ],
)
def test_worker_filter_only_applies_to_taskiq_bindings(
    monkeypatch: pytest.MonkeyPatch, args: list[str]
) -> None:
    monkeypatch.setattr(sys, "argv", ["kafka", *args])

    with pytest.raises(SystemExit) as failure:
        parse_arguments()

    assert failure.value.code == 2
