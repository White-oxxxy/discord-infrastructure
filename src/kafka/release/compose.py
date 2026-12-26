from dataclasses import replace
from pathlib import Path

from src.kafka.catalog.settings import Environment, Scope
from src.kafka.exception import AdmissionError
from src.kafka.topology.provisioner import TopicProvisioner


def local_environment(env: Environment, cluster: str, port: int) -> Environment:
    if env.admin.security_protocol != "PLAINTEXT" or not 1 <= port <= 65535:
        raise AdmissionError("Expected a local plaintext listener")

    return replace(
        env,
        cluster_id=cluster,
        admin=replace(env.admin, bootstrap_servers=f"127.0.0.1:{port}"),
    )


def manifest_path(path: Path | None, scope: Scope) -> Path:
    if path is None:
        path = Path(".kafka-state/manifest")
        legacy = Path(".guild-bindings/manifest")

        if scope == "guild" and legacy.exists():
            if path.exists():
                raise AdmissionError("Competing Guild manifests")

            return legacy

    if scope == "guild":
        return path

    return path.with_name(f"{scope}.{path.name}")


def bootstrap(provisioner: TopicProvisioner) -> str:
    if not provisioner.manifest.initial:
        return provisioner.verify()

    plan = provisioner.plan()

    if plan.blocked:
        raise AdmissionError("\n".join(plan.blocked))

    return provisioner.apply(plan.digest)
