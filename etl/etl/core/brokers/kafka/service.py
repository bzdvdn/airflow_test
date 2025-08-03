import logging
import json
import time

from etl.core.config import ApplicationConfig
from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.consumer.fetcher import ConsumerRecord

logger = logging.getLogger("kafka_service")

kafka_config = ApplicationConfig.dependencies["kafka"]


class KafkaService(object):
    def __init__(self, group_id: str, topic: str, enable_auto_commit: bool = False):

        self.topic = topic
        self._consumer = KafkaConsumer(
            auto_offset_reset="earliest",  # Reading from the beginning
            enable_auto_commit=enable_auto_commit,  # Usually do not commit on read
            group_id=group_id,
            **kafka_config.connection_settings,
        )

    @staticmethod
    def value_serializer(value: dict) -> bytes:
        return json.dumps(value).encode("utf-8")

    @classmethod
    def produce(cls, topic: str, data: dict):
        producer = KafkaProducer(
            value_serializer=cls.value_serializer,
            **kafka_config.connection_settings,
        )
        try:
            future = producer.send(topic, data)
            metadata = future.get(timeout=kafka_config.timeout)  # type: ignore
            logging.info(
                "Delivered to %s[%d] offset=%d data=%s",
                metadata.topic,
                metadata.partition,
                metadata.offset,
                data,
            )
        finally:
            producer.flush()
            producer.close()

    def read_messages(self, batch_size: int | None = None) -> list[ConsumerRecord]:
        """
        Function that gets certain amount of messages (or all to the end)
        from Kafka Topic defined in init.

        Be very careful when editing!
        """

        # subscribing is needed to trigger rebalancing consumers in group
        logger.info(f"Subs to topic: {self.topic}")
        self._consumer.subscribe([self.topic])

        result = []
        count = 0
        assigned_partitions = set()

        logger.info("Assigned")
        while True:
            # getting messages and waiting rebalancing with the same command - poll
            poll_answer: dict[TopicPartition, list[ConsumerRecord]] = (
                self._consumer.poll(
                    timeout_ms=kafka_config.read_timeout,  # type: ignore
                    max_records=batch_size - count if batch_size else None,
                )
            )

            # Poll answer is always empty till the end of rebalancing,
            # that's why we're checking consumer.assignment().
            # When it's set we can trust an answer.
            if not assigned_partitions:
                if check_assigned := self._consumer.assignment():
                    assigned_partitions = check_assigned
                    logger.info(f"Assigned partitions: {assigned_partitions=}")
                else:
                    # let threaded jobs in Kafka Python work a bit
                    time.sleep(0.1)
                    continue

            # triggers in the end of topic
            if assigned_partitions and not poll_answer:
                break

            for _, messages in poll_answer.items():
                result.extend(messages)
                count += len(messages)
                logger.info(f"Messages received: {len(messages)}")

            # triggers on the end of batch to get exact amount of messages
            if batch_size and count >= batch_size:
                break
        return result

    def commit(self):
        self._consumer.commit()

    def unsubscribe(self):
        self._consumer.unsubscribe()

    def close(self):
        self._consumer.close()

    def finish(self):
        self._consumer.commit()
        self._consumer.unsubscribe()
        self.close()
