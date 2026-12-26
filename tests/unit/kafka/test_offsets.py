import json
from dataclasses import asdict, replace
from pathlib import Path
from unittest.mock import Mock

import pytest

from src.kafka.exception import AdmissionError
from src.kafka.offsets.monitor import position
from src.kafka.offsets.recovery import OffsetRecovery, load_checkpoint
from src.kafka.topology.types import OffsetRange


@pytest.mark.parametrize(
    ("committed", "status", "lag"),
    [
        (None, "missing", None),
        (0, "expired", None),
        (2, "lagging", 3),
        (5, "current", 0),
        (6, "ahead", None),
    ],
)
def test_position(committed: int | None, status: str, lag: int | None) -> None:
    result = position(0, 2, 5, committed)

    assert result.status == status
    assert result.lag == lag


@pytest.mark.parametrize(("low", "high", "offset"), [(-1, 0, 0), (3, 2, 1), (0, 2, -1)])
def test_invalid_offsets(low: int, high: int, offset: int) -> None:
    with pytest.raises(AdmissionError):
        position(0, low, high, offset)


def test_checkpoint(tmp_path: Path, recovery: OffsetRecovery) -> None:
    path = tmp_path / "lag.json"
    payload = json.dumps(asdict(recovery.checkpoint))
    path.write_text(payload)

    assert load_checkpoint(path) == recovery.checkpoint

    path.write_text(payload.replace('"lag": 2', '"lag": 1'))
    with pytest.raises(AdmissionError, match="Inconsistent"):
        load_checkpoint(path)

    path.write_text("{}")
    with pytest.raises(AdmissionError, match="Invalid"):
        load_checkpoint(path)


@pytest.mark.parametrize("field", ["cluster_id", "topic_id", "group", "topic"])
def test_foreign_checkpoint(recovery: OffsetRecovery, field: str) -> None:
    recovery.checkpoint = replace(recovery.checkpoint, **{field: "other"})

    with pytest.raises(AdmissionError, match="does not match"):
        recovery.plan("group", "a", 0)


@pytest.mark.parametrize("committed", [0, 1, 2, 5, 6])
def test_existing_position_is_preserved(
    recovery: OffsetRecovery, groups: Mock, committed: int
) -> None:
    groups.committed.return_value = {0: committed}
    plan = recovery.plan("group", "a", 0)

    with pytest.raises(AdmissionError, match="Blocked"):
        recovery.restore("group", "a", 0, plan.digest)

    groups.restore.assert_not_called()


@pytest.mark.parametrize(
    ("low", "high", "reason"), [(3, 5, "Unavailable"), (0, 3, "regressed")]
)
def test_changed_log(
    recovery: OffsetRecovery, config_adapter: Mock, low: int, high: int, reason: str
) -> None:
    config_adapter.offsets.return_value = {0: OffsetRange(earliest=low, latest=high)}

    plan = recovery.plan("group", "a", 0)
    assert any(reason in message for message in plan.blocked)


def test_group_restarted(recovery: OffsetRecovery, groups: Mock) -> None:
    plan = recovery.plan("group", "a", 0)
    groups.inactive.return_value = False

    with pytest.raises(AdmissionError, match="Blocked"):
        recovery.restore("group", "a", 0, plan.digest)

    groups.restore.assert_not_called()


def test_stale_digest(recovery: OffsetRecovery, groups: Mock) -> None:
    with pytest.raises(AdmissionError, match="stale"):
        recovery.restore("group", "a", 0, "other")

    groups.restore.assert_not_called()


def test_unconfirmed_write_is_not_retried(
    recovery: OffsetRecovery, groups: Mock
) -> None:
    plan = recovery.plan("group", "a", 0)

    with pytest.raises(AdmissionError, match="Unconfirmed"):
        recovery.restore("group", "a", 0, plan.digest)

    groups.restore.assert_called_once_with("group", "a", 0, 2)
