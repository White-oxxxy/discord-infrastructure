import os

import pytest
from confluent_kafka import Consumer, Producer, TopicPartition


@pytest.mark.skipif(
    "TEST_IMPORT_PORT" not in os.environ, reason="Requires isolated Kafka"
)
def test_import_preserves_offset_and_records() -> None:
    servers = f"127.0.0.1:{os.environ['TEST_IMPORT_PORT']}"
    topic = "analytics.logs.v1"
    before = os.environ["TEST_IMPORT_STAGE"] == "before"

    if before:
        producer = Producer({"bootstrap.servers": servers})
        producer.produce(topic, value=b"first")
        producer.produce(topic, value=b"second")
        assert producer.flush(10) == 0

    consumer = Consumer(
        {
            "bootstrap.servers": servers,
            "group.id": "import-check",
            "enable.auto.commit": False,
        }
    )
    partition = TopicPartition(topic, 0)

    try:
        consumer.assign([TopicPartition(topic, 0, 0)])
        assert consumer.get_watermark_offsets(partition, timeout=10) == (0, 2)

        for payload in (b"first", b"second"):
            message = consumer.poll(10)
            assert message is not None and message.error() is None
            assert message.value() == payload

            if before and payload == b"first":
                consumer.commit(message=message, asynchronous=False)

        assert consumer.committed([partition], timeout=10)[0].offset == 1
    finally:
        consumer.close()
