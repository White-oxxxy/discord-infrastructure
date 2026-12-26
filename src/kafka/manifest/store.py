import fcntl
import os
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory

from src.kafka.exception import AdmissionError
from src.kafka.manifest.codec import parse_manifest


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class ManifestStore:
    path: Path
    initial: bool = False

    def read(self, cluster: str) -> dict[str, str]:
        if not self.initial:
            return parse_manifest(self.path.read_text(), cluster)

        if self.path.exists() or self.path.is_symlink():
            raise AdmissionError("Initial setup requires a new manifest")

        return {}

    @contextmanager
    def lock(self) -> Iterator[None]:
        directory = self.path.parent
        directory.mkdir(parents=True, exist_ok=True)

        with (directory / ".topology.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            yield

    def save(self, content: str) -> None:
        with TemporaryDirectory(dir=self.path.parent) as stage:
            staged = Path(stage) / "manifest"

            with staged.open("x", encoding="utf-8") as output:
                output.write(content)
                output.flush()
                os.fsync(output.fileno())

            if self.initial:
                os.link(staged, self.path)
            else:
                os.replace(staged, self.path)
