import sys
from pathlib import Path
from confluent_kafka import Consumer, TopicPartition

BASE_DIR = Path(__file__).resolve().parents[2]
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

from processing.redis.config import CONSUMER_GROUP_ID, KAFKA_CONFIG, KAFKA_TOPICS  # noqa: E402


def main() -> None:
    consumer = Consumer({
        **KAFKA_CONFIG,
        "group.id": CONSUMER_GROUP_ID,
        "enable.auto.commit": False,
    })

    try:
        for topic in KAFKA_TOPICS:
            metadata = consumer.list_topics(topic, timeout=15)
            topic_metadata = metadata.topics.get(topic)

            if not topic_metadata:
                print(f"\nTopic not found: {topic}")
                continue

            partitions = [
                TopicPartition(topic, partition_id)
                for partition_id in topic_metadata.partitions
            ]

            committed = consumer.committed(partitions, timeout=15)

            print(f"\nTopic: {topic}")

            for tp in committed:
                low, high = consumer.get_watermark_offsets(
                    TopicPartition(tp.topic, tp.partition),
                    timeout=15,
                )

                committed_offset = tp.offset
                lag = max(0, high - committed_offset) if committed_offset >= 0 else None

                print(
                    f"Partition={tp.partition} "
                    f"committed={committed_offset} "
                    f"low={low} high={high} lag={lag}"
                )
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
