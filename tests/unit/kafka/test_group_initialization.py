import sys
from unittest.mock import Mock

import pytest

from src.kafka.cli.arguments import parse_arguments
from src.kafka.exception import AdmissionError
from src.kafka.offsets.initialization import GroupInitializer
from src.kafka.offsets.monitor import GroupMonitor
from src.kafka.topology.types import OffsetRange


def test_initialize_preserves_backlog(
    group_monitor: GroupMonitor, groups: Mock
) -> None:
    initializer = GroupInitializer(monitor=group_monitor, topics=("a",))
    plan = initializer.plan("group")
    assert plan.blocked == []
    assert plan.target == 0
    groups.write_positions.assert_not_called()

    groups.committed.side_effect = [{0: None}, {0: 0}]
    (result,) = initializer.initialize("group", plan.digest)

    groups.write_positions.assert_called_once_with("group", {("a", 0): 0})
    assert result.partitions[0].committed == 0
    assert result.partitions[0].lag == 5


@pytest.mark.parametrize("committed", [0, 3, 5, 6])
def test_cannot_reinitialize_existing_position(
    group_monitor: GroupMonitor, groups: Mock, committed: int
) -> None:
    groups.committed.return_value = {0: committed}
    initializer = GroupInitializer(monitor=group_monitor, topics=("a",))
    plan = initializer.plan("group")
    assert plan.blocked

    with pytest.raises(AdmissionError, match="Blocked"):
        initializer.initialize("group", plan.digest)

    groups.write_positions.assert_not_called()


def test_cannot_start_after_history_expired(
    group_monitor: GroupMonitor, config_adapter: Mock, groups: Mock
) -> None:
    config_adapter.offsets.return_value = {0: OffsetRange(earliest=2, latest=2)}
    initializer = GroupInitializer(monitor=group_monitor, topics=("a",))
    plan = initializer.plan("group")

    assert any("history" in reason for reason in plan.blocked)
    with pytest.raises(AdmissionError, match="Blocked"):
        initializer.initialize("group", plan.digest)

    groups.write_positions.assert_not_called()


@pytest.mark.parametrize(
    "change", ["active", "existing", "boundaries", "position", "group"]
)
def test_initialization_rechecks_plan_under_lock(
    group_monitor: GroupMonitor, config_adapter: Mock, groups: Mock, change: str
) -> None:
    initializer = GroupInitializer(monitor=group_monitor, topics=("a",))
    plan = initializer.plan("group")
    group = "group"

    match change:
        case "active":
            groups.inactive.return_value = False
        case "existing":
            groups.absent.return_value = False
        case "boundaries":
            config_adapter.offsets.return_value = {0: OffsetRange(earliest=0, latest=6)}
        case "position":
            groups.committed.return_value = {0: 1}
        case "group":
            group = "other"

    with pytest.raises(AdmissionError, match="stale"):
        initializer.initialize(group, plan.digest)

    groups.write_positions.assert_not_called()


def test_incomplete_initialization_requires_inspection(
    group_monitor: GroupMonitor, groups: Mock
) -> None:
    initializer = GroupInitializer(monitor=group_monitor, topics=("a",))
    plan = initializer.plan("group")

    with pytest.raises(AdmissionError, match="Unconfirmed"):
        initializer.initialize("group", plan.digest)

    groups.write_positions.assert_called_once()


@pytest.mark.parametrize(
    "arguments",
    [
        ["group-init-plan"],
        ["group-init-plan", "--group", "g", "--topic", "a"],
        ["group-init-plan", "--group", "g", "--partition", "0"],
        ["group-init-plan", "--group", "g", "--scope", "taskiq"],
        ["group-init-plan", "--group", "g", "--checkpoint", "saved"],
        ["group-init", "--group", "g", "--approve", "id", "--consumers-stopped"],
        ["group-init", "--group", "g", "--approve", "id", "--new-group"],
        ["group-init", "--group", "g", "--new-group", "--consumers-stopped"],
    ],
)
def test_group_initialization_requires_explicit_intent(
    monkeypatch: pytest.MonkeyPatch, arguments: list[str]
) -> None:
    monkeypatch.setattr(sys, "argv", ["kafka", *arguments])

    with pytest.raises(SystemExit) as failure:
        parse_arguments()

    assert failure.value.code == 2
