"""Send dead-lettered messages back to the topic they came from.

    python -m common.replay_dlq            # list what is waiting
    python -m common.replay_dlq --execute  # replay it

Replays use a committed consumer group, so a record is only replayed once.
Fix the cause first: a message that is still invalid returns to the topic.
"""

from __future__ import annotations

import argparse

from confluent_kafka import TopicPartition

from common import config
from common.kafka import make_consumer, make_producer, publish


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--idle-seconds", type=float, default=10)
    args = parser.parse_args()

    consumer, producer = make_consumer("dlq-replay"), make_producer()
    # Stop at the current end, so a message that fails again is not replayed forever.
    metadata = consumer.list_topics(config.DLQ_TOPIC, timeout=30).topics[config.DLQ_TOPIC]
    if len(metadata.partitions) != 1:
        raise SystemExit(f"{config.DLQ_TOPIC} must exist with exactly one partition")
    _, end = consumer.get_watermark_offsets(TopicPartition(config.DLQ_TOPIC, 0), timeout=30)
    consumer.subscribe([config.DLQ_TOPIC])
    count = 0
    try:
        while (message := consumer.poll(args.idle_seconds)) is not None:
            if message.error():
                raise SystemExit(str(message.error()))
            if message.offset() >= end:
                break
            headers = {name: value.decode() for name, value in message.headers() or []}
            print(f"{message.key()} from {headers.get('source_topic')}: {headers.get('error')}")
            if args.execute:
                publish(producer, headers["source_topic"], message.key(), message.value())
                consumer.commit(message=message, asynchronous=False)
            count += 1
            if message.offset() + 1 >= end:
                break
    finally:
        consumer.close()
    print(f"{count} message(s) {'replayed' if args.execute else 'waiting'}")


if __name__ == "__main__":
    main()
