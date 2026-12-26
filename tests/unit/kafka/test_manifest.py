from pathlib import Path

import pytest

from src.kafka.exception import AdmissionError
from src.kafka.manifest.codec import parse_manifest, render_manifest
from src.kafka.manifest.store import ManifestStore
from tests.factories.kafka import CLUSTER, IDENTITY


def test_manifest_preserves_binding_order() -> None:
    content = f"{CLUSTER}\nz {IDENTITY}\na {'c' * 21}A\n"

    bindings = parse_manifest(content, CLUSTER)

    assert render_manifest(CLUSTER, bindings) == content


def test_duplicate_binding_is_rejected() -> None:
    content = f"{CLUSTER}\na {IDENTITY}\na {IDENTITY}\n"

    with pytest.raises(AdmissionError):
        parse_manifest(content, CLUSTER)


def test_initial_save_never_replaces_existing_file(tmp_path: Path) -> None:
    store = ManifestStore(path=tmp_path / "manifest", initial=True)
    store.path.write_text("existing")

    with pytest.raises(FileExistsError):
        store.save("replacement")

    assert store.path.read_text() == "existing"


def test_lock_is_released_after_error(tmp_path: Path) -> None:
    store = ManifestStore(path=tmp_path / "manifest")

    with pytest.raises(BlockingIOError), store.lock(), store.lock():
        pytest.fail("Concurrent lock acquired")

    with store.lock():
        store.save("updated")

    assert store.path.read_text() == "updated"
