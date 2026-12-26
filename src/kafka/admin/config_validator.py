from src.kafka.admin.settings import AdminConfig
from src.kafka.exception import InvalidCatalogError


class AdminConfigValidator:
    @staticmethod
    def validate(config: AdminConfig) -> None:
        if not config.bootstrap_servers.strip() or config.timeout_seconds <= 0:
            raise InvalidCatalogError("Invalid Kafka address or timeout")

        if config.security_protocol == "SASL_SSL":
            if not (config.ca_location and config.username and config.password):
                raise InvalidCatalogError("Missing Kafka admin credentials or CA")
        elif config.ca_location or config.username or config.password:
            raise InvalidCatalogError("Unexpected credentials for plaintext Kafka")
