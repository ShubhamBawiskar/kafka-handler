from confluent_kafka import Producer
import json

from config import config
from logger import console_logger
from kafka_handler.kafka_consumer import KafkaConsumerHandler


class KafkaProducerHandler(KafkaConsumerHandler):
    def __init__(self) -> None:
        KafkaConsumerHandler.__init__(self)

        self.config = {
            "bootstrap.servers": config.KAFKA_SERVERS,
            "security.protocol": config.KAFKA_SECURITY_PROTOCOL,
            "sasl.username": config.KAFKA_SASL_USERNAME,
            "sasl.password": config.KAFKA_SASL_PASSWORD,
            "sasl.mechanism": config.KAFKA_SASL_MECHANISM,
            "message.timeout.ms": 10000,
            "compression.type": "snappy",
            "message.max.bytes": 5242880,
            "partitioner": "murmur2",
            "max.in.flight.requests.per.connection": 1,  # Ensure strict ordering
            "enable.idempotence": True,  # Prevent duplicate messages
            "linger.ms": 5,  # Wait up to 5 ms for batching
        
        }

        self.producer = Producer(**self.config)

    def produce_data(
        self,
        topic: str,
        value: dict,
        key: str = None,
        headers: dict = {},
        partition: int = None,
    ) -> bool:
        data = {
            "key": key,
            "headers": [],
            "value": value if type(value) == bytes else json.dumps(value),
        }

        for k, v in headers.items():
            data["headers"].append((k, str(v) if type(v) != dict else json.dumps(v)))

        
        if isinstance(partition, int):
            self.producer.produce(topic=topic, partition=partition, **data)
        else:
            self.producer.produce(topic=topic, **data)
        self.producer.flush()
        return True