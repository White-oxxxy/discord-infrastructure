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
