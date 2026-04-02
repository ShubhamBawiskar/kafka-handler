from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import TopicPartition, KafkaError
import threading
import queue
import json
import datetime

from kafka_handler.kafka_producer import KafkaProducerHandler
from logger import console_logger
from config import config


class KafkaHandler(KafkaProducerHandler):
    def __init__(self) -> None:
        KafkaProducerHandler.__init__(self)
        self.adminClient = AdminClient(self.config)

    # def consume_data(self, **kwargs):
    #     return super().consume_data(**kwargs)

    def produce_data(
        self,
        topic: str,
        value: dict,
        key: str = None,
        headers: dict = {},
        partition: int = None,
    ):
        return super().produce_data(topic, value, key, headers, partition)

    def create_topic(
        self, topic_name: str, num_of_partitions: int = 1, replication_factor: int = 1
    ):
        try:
            configs = {
                "cleanup.policy": "delete",
                "min.cleanable.dirty.ratio": 0.001,
                "retention.ms": 2000,
                "retention.bytes": 10000000,
                "delete.retention.ms": 2000,
                "max.message.bytes": 5242880,
                "min.compaction.lag.ms": 2000,
            }
            new_topic = NewTopic(
                topic_name, num_of_partitions, replication_factor, config=configs
            )
            self.adminClient.create_topics([new_topic])
            return True
        except Exception as e:
            console_logger.error(e)
            return False

    def delete_topic(self, topic_name: str):
        try:
            self.adminClient.delete_topics(topics=[topic_name])
            return True
        except Exception as e:
            console_logger.error(e)
            return False


class Connector(KafkaHandler):
    def __init__(self):
        KafkaHandler.__init__(self)
        self.message_queue = queue.Queue()
        self.event_queue = queue.Queue()

        self.data_callback = None
        self.event_callback = None

        self._running = False

    def consume_events(self, func):
        """Decorator to register a function for processing event messages."""
        self.event_callback = func
        return func
    
    def consume_data(self, func):
        """Decorator to register a function for processing data messages."""
        self.data_callback = func
        return func

    def _worker_thread(self, q, callback, name):

        console_logger.debug(f"Starting {name} worker thread")
        while self._running:
            try:
                # blocking get with timeout to allow checking self._running
                data = q.get(timeout=1.0)
                if callback:
                    try:
                        callback(**data)
                    except Exception as e:
                        console_logger.error(f"Error in {name} callback: {e}")
                q.task_done()
            except queue.Empty:
                continue
            except Exception as e:
                console_logger.error(f"Unexpected error in {name} worker: {e}")

    def _kafka_consumer_worker(self):
        console_logger.debug("Starting Kafka consumer thread")

        partitions = []

        if config.CONSUMER_PRODUCER_TOPIC_PARTITION_MAPPING:
            for topic_name in config.CONSUMER_PRODUCER_TOPIC_PARTITION_MAPPING:
                if any(config.CONSUMER_PRODUCER_TOPIC_PARTITION_MAPPING[topic_name]):
                    for (
                        partition
                    ) in config.CONSUMER_PRODUCER_TOPIC_PARTITION_MAPPING[topic_name]:
                        try:
                            _, high_offset = self.consumer.get_watermark_offsets(
                                TopicPartition(topic_name, int(partition))
                            )
                            partitions.append(
                                TopicPartition(topic_name, int(partition), high_offset),
                            )
                        except Exception as e:
                            console_logger.error(
                                f"Error getting offsets for {topic_name}:{partition}: {e}"
                            )

        try:
            _, high_offset = self.consumer.get_watermark_offsets(
                TopicPartition(config.INTRA_COMM_TOPIC, 0)
            )
            partitions.append(TopicPartition(config.INTRA_COMM_TOPIC, 0, high_offset))

        except Exception as e:
            console_logger.error(
                f"Error getting offsets for event topic {config.INTRA_COMM_TOPIC}: {e}"
            )

        if not partitions:
            console_logger.warning("No partitions assigned to Kafka consumer")
        else:
            self.consumer.assign(partitions)

        while self._running:
            try:
                message = self.consumer.poll(0.1)
                if message is None:
                    continue
                if message.error():
                    if message.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    else:
                        console_logger.error(f"Kafka error: {message.error()}")
                        continue

                try:
                    payload = json.loads(message.value())
                    data = payload.get("data", {})

                    if "timeStamp" not in data:
                        data["timeStamp"] = {}
                    data["timeStamp"][
                        "usecaseIn"
                    ] = datetime.datetime.utcnow().strftime("%d-%m-%Y %H:%M:%S.%f")

                    # Route based on topic
                    if message.topic() == config.INTRA_COMM_TOPIC:
                        self.event_queue.put(data)
                    else:
                        self.message_queue.put(data)

                except json.JSONDecodeError:
                    console_logger.error(
                        f"Failed to decode message from {message.topic()}"
                    )
                except Exception as e:
                    console_logger.error(f"Error processing message: {e}")

            except Exception as e:
                console_logger.error(f"Error in Kafka consumer loop: {e}")

        self.consumer.close()
        console_logger.debug("Kafka consumer closed")

    def run(self):
        self._running = True

        # Start data worker
        data_thread = threading.Thread(
            target=self._worker_thread,
            args=(self.message_queue, self.data_callback, "data"),
            daemon=True,
        )
        data_thread.start()

        # Start event worker
        event_thread = threading.Thread(
            target=self._worker_thread,
            args=(self.event_queue, self.event_callback, "event"),
            daemon=True,
        )
        event_thread.start()

        # Start Kafka consumer thread
        kafka_thread = threading.Thread(target=self._kafka_consumer_worker, daemon=True)
        kafka_thread.start()

        try:
            while self._running:
                # Keep main thread alive
                threading.Event().wait(1.0)
        except KeyboardInterrupt:
            console_logger.info("Stopping connector...")
            self._running = False
            # Give threads a moment to finish
            kafka_thread.join(timeout=2.0)
            console_logger.info("Connector stopped.")

