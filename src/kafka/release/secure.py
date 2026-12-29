import sys
from dataclasses import asdict
from pathlib import Path

import tomli_w

from src.kafka.catalog.factory import CatalogFactory
from src.kafka.catalog.loader import load_config
from src.kafka.catalog.settings import Environment
from src.kafka.exception import TopologyError
from src.kafka.release.compose import local_environment
from src.kafka.release.routes import load_routes


def prepare_topology(
    catalog: Path,
    cluster: str,
    port: int,
    ca: Path,
    output: Path,
) -> None:
    base = load_config(Environment, path=catalog / "environments/local.toml")
    env = local_environment(base, cluster, port)
    factory = CatalogFactory(catalog, env)
    guild = factory.topics("guild")
    load_routes(catalog, set(guild))

    settings = asdict(env)
    settings["admin"] = {
        "bootstrap_servers": env.admin.bootstrap_servers,
        "timeout_seconds": env.admin.timeout_seconds,
        "security_protocol": "SASL_SSL",
        "ca_location": str(ca),
    }

    topics = [*guild, *factory.topics("taskiq")]
    groups = [route.group_id for route in factory.catalog.taskiq.values()]

    (output / "admin.toml").write_text(tomli_w.dumps(settings))
    (output / "topics").write_text("\n".join(topics) + "\n")
    (output / "groups").write_text("\n".join(groups) + "\n")


if __name__ == "__main__":
    try:
        _, cluster, port, ca, output = sys.argv
        prepare_topology(
            Path("config/kafka"), cluster, int(port), Path(ca), Path(output)
        )
    except (OSError, ValueError, TopologyError) as error:
        sys.exit(str(error))
