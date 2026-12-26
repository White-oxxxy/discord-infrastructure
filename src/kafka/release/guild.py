import tomllib
from copy import deepcopy
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory, mkdtemp
from typing import Any

import tomli_w

from src.kafka.exception import InvalidCatalogError
from src.kafka.manifest.codec import parse_manifest
from src.kafka.release.routes import GuildRoutes


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class GuildRelease:
    root: Path
    cluster: str
    routes: GuildRoutes
    registry: str | None = None

    def prepare(self, path: Path, servers: str) -> dict[str, Any]:
        with path.open("rb") as source:
            config = tomllib.load(source)

        kafka = config.get("kafka")
        if not isinstance(kafka, dict) or "topology" in kafka:
            raise InvalidCatalogError("Expected Kafka settings without bindings")

        if self.registry is None:
            return config

        registry = config.pop("schema_registry", {})
        if (
            not isinstance(registry, dict)
            or set(registry) != {"url", "auto_register"}
            or registry["auto_register"] is not False
        ):
            raise InvalidCatalogError("Expected read-only Schema Registry settings")

        for name in ("kafka", "taskiq"):
            section = config.get(name)
            if (
                not isinstance(section, dict)
                or section.get("security_protocol") != "PLAINTEXT"
                or "bootstrap_servers" not in section
                or any(key.startswith(("sasl_", "ssl_")) for key in section)
            ):
                raise InvalidCatalogError(f"Invalid {name} template")

            section.update(
                bootstrap_servers=[servers],
                security_protocol="SASL_SSL",
                sasl_mechanism="SCRAM-SHA-512",
                ssl_ca_location=str(self.root / "clients/ca.pem"),
            )

        return config

    def publish(self, base: dict[str, Any], manifest: str) -> Path:
        bindings = parse_manifest(manifest, self.cluster)
        self.root.mkdir(parents=True, exist_ok=True)

        with TemporaryDirectory(dir=self.root) as directory:
            stage = Path(directory) / "config"
            stage.mkdir(mode=0o700)
            (stage / "manifest").write_text(manifest)

            for process, names in (
                ("consumer", self.routes.consumer),
                ("outbox", self.routes.outbox),
            ):
                config = deepcopy(base)
                selected = [
                    {"logical_name": name, "physical_name": name, "topic_id": identity}
                    for name, identity in bindings.items()
                    if name in names
                ]
                if len(selected) != len(names):
                    raise InvalidCatalogError(f"No bindings for Guild {process}")

                config["kafka"]["topology"] = {
                    "cluster_id": self.cluster,
                    "bindings": selected,
                }
                if self.registry:
                    config["schema_registry"] = self._registry_settings(process)

                (stage / f"{process}.toml").write_text(tomli_w.dumps(config))

            if self.registry:
                (stage / "taskiq.toml").write_text(tomli_w.dumps(base))

            release = Path(mkdtemp(prefix="release.", dir=self.root))
            return stage.rename(release / "config")

    def _registry_settings(self, process: str) -> dict[str, str | bool]:
        tls = self.root / "registry-tls" / f"guild-{process}"

        return {
            "url": f"https://{self.registry}",
            "auto_register": False,
            "ssl_ca_location": str(tls / "ca.pem"),
            "ssl_certificate_location": str(tls / "cert.pem"),
            "ssl_key_location": str(tls / "key.pem"),
        }
