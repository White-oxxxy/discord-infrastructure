import sys
import tomllib

from confluent_kafka import KafkaException
from discord_python_common.kafka import KafkaTopologyException

from src.kafka.cli.commands import main
from src.kafka.exception import TopologyError

if __name__ == "__main__":
    try:
        sys.exit(main())
    except (
        TopologyError,
        KafkaTopologyException,
        OSError,
        tomllib.TOMLDecodeError,
    ) as exc:
        sys.exit(str(exc))
    except KafkaException as error:
        sys.exit(f"Kafka admin request failed: {error.args[0].name()}")
