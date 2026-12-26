import os
import tomllib
from pathlib import Path
from typing import Any

from adaptix import ExtraForbid, Retort, name_mapping
from adaptix.load_error import LoadError

from src.kafka.admin.config_validator import AdminConfigValidator
from src.kafka.catalog.settings import Environment
from src.kafka.exception import InvalidCatalogError

_retort = Retort(recipe=[name_mapping(extra_in=ExtraForbid())])


def load_config[T](
    config_type: type[T],
    config_scope: str | None = None,
    path: Path | None = None,
) -> T:
    source = path or Path(
        os.getenv("CONFIG_PATH", "config/kafka/environments/local.toml")
    )

    try:
        data: dict[str, Any] = tomllib.loads(source.read_text())

        if config_scope:
            data = data[config_scope]

        if config_type is Environment:
            _load_admin_credentials(data["admin"])

        config = _retort.load(data, config_type)
    except LoadError, KeyError, ValueError, TypeError:
        raise InvalidCatalogError(f"Invalid configuration in {source}") from None

    if isinstance(config, Environment):
        AdminConfigValidator.validate(config.admin)

    return config


def _load_admin_credentials(admin: object) -> None:
    if not isinstance(admin, dict) or {"username", "password"} & admin.keys():
        raise InvalidCatalogError("Keep Kafka admin credentials in the environment")

    if admin.get("security_protocol") == "SASL_SSL":
        admin["username"] = os.getenv("KAFKA_ADMIN_USERNAME")
        admin["password"] = os.getenv("KAFKA_ADMIN_PASSWORD")
