from pathlib import Path

from src.kafka.manifest.codec import render_manifest
from src.kafka.topology.types import ObservedTopic, Topic

CLUSTER = "MkU3OEVBNTcwNTJENDM2Qk"
IDENTITY = "b" * 21 + "A"
TOPIC = Topic(partitions=1, replicas=1, config={"retention.ms": "1000"})
OBSERVED = ObservedTopic(
    topic_id=IDENTITY,
    partitions=1,
    replicas=(1,),
    config=TOPIC.config,
)


def prepare_topics(
    path: Path,
    topics: dict[str, Topic],
) -> dict[str, ObservedTopic]:
    observed = {
        name: ObservedTopic(
            topic_id=chr(ord("a") + index) * 21 + "A",
            partitions=topic.partitions,
            replicas=(topic.replicas,) * topic.partitions,
            config=topic.config,
        )
        for index, (name, topic) in enumerate(topics.items())
    }

    bindings = {name: topic.topic_id for name, topic in observed.items()}
    path.write_text(render_manifest(CLUSTER, bindings))

    return observed
