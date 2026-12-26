from confluent_kafka.admin import AdminClient

from src.kafka.admin.settings import AdminConfig


class AdminClientFactory:
    @staticmethod
    def create(config: AdminConfig) -> AdminClient:
        options = {
            "bootstrap.servers": config.bootstrap_servers,
            "security.protocol": config.security_protocol,
            "allow.auto.create.topics": False,
        }
        if config.security_protocol == "SASL_SSL":
            options.update(
                {
                    "sasl.mechanism": "SCRAM-SHA-512",
                    "sasl.username": config.username,
                    "sasl.password": config.password,
                    "ssl.ca.location": config.ca_location,
                }
            )

        return AdminClient(options)
