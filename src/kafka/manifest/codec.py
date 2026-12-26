from discord_python_common.kafka import (
    KafkaTopicBinding,
    KafkaTopologyConfig,
    KafkaTopologyValidator,
)

from src.kafka.exception import AdmissionError


def validate_bindings(cluster: str, identities: dict[str, str]) -> None:
    config = KafkaTopologyConfig(
        cluster_id=cluster,
        bindings=tuple(
            KafkaTopicBinding(
                logical_name=name,
                physical_name=name,
                topic_id=identity,
            )
            for name, identity in identities.items()
        ),
    )

    KafkaTopologyValidator.validate(config, required=set(identities))


def parse_manifest(content: str, cluster: str) -> dict[str, str]:
    lines = content.splitlines()

    if not lines or lines[0] != cluster:
        raise AdmissionError("Manifest belongs to another cluster")

    identities = {}

    for line in lines[1:]:
        fields = line.split()

        if len(fields) != 2 or fields[0] in identities:
            raise AdmissionError("Invalid or duplicate binding")

        identities[fields[0]] = fields[1]

    validate_bindings(cluster, identities)

    return identities


def render_manifest(cluster: str, identities: dict[str, str]) -> str:
    validate_bindings(cluster, identities)

    lines = [cluster]
    lines.extend(f"{name} {identity}" for name, identity in identities.items())

    return "\n".join(lines) + "\n"
