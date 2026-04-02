from confluent_kafka import Consumer, KafkaError,TopicPartition
import json
import queue
import datetime

from config import config
from logger import console_logger



class KafkaConsumerHandler:
    def __init__(self) -> None:
        self.config = {
            "bootstrap.servers": config.KAFKA_SERVERS,
            "security.protocol": config.KAFKA_SECURITY_PROTOCOL,
            "sasl.username": config.KAFKA_SASL_USERNAME,
            "sasl.password": config.KAFKA_SASL_PASSWORD,
            "sasl.mechanism": config.KAFKA_SASL_MECHANISM,
            "auto.offset.reset": config.KAFKA_AUTO_OFFSET_RESET,
            "group.id": config.KAFKA_CONSUMER_GROUP,
            "max.poll.interval.ms": 600000,  # 10 minutes
            "session.timeout.ms": 30000,  # 30 seconds
            "heartbeat.interval.ms": 10000,  # 10 seconds
            "enable.auto.commit": False,
            
        }
        self.consumer = Consumer(**self.config)



    def tuple_to_dict(self, data):
        result = {}
        for key, value in data:
            try:
                decoded_value = json.loads(value.decode("utf-8"))
            except (json.JSONDecodeError, AttributeError):
                decoded_value = (
                    value.decode("utf-8") if isinstance(value, bytes) else value
                )

            result[key] = decoded_value

        return result
    
    def consume_from_source(self, topic, partition, offset):
        self.config["group.id"] = "consume_data"
        consumer = Consumer(**self.config)

        partition = TopicPartition(
            topic=topic,
            partition=int(partition),
            offset=int(offset),
        )

        consumer.assign([partition])
        while True:
            message = consumer.poll()
            frame = message.value()
            if message.offset() != offset:
                print(f"*** IMAGE NOT FOUND (Offset reset to - {message.offset()} | Original offset - {offset}) ***")
                frame = None

            consumer.close()
            return frame
        
    def consume_data(self, func) -> None:
        partitions = []
        if config.CONSUMER_PRODUCER_TOPIC_PARTITION_MAPPING:
            for topic_name in config.CONSUMER_PRODUCER_TOPIC_PARTITION_MAPPING:
                if any(config.CONSUMER_PRODUCER_TOPIC_PARTITION_MAPPING[topic_name]):
                    for partition in config.CONSUMER_PRODUCER_TOPIC_PARTITION_MAPPING[
                        topic_name
                    ]:
                        _, high_offset = self.consumer.get_watermark_offsets(
                            TopicPartition(topic_name, int(partition))
                        )
                        partitions.append(
                            TopicPartition(topic_name, int(partition), high_offset),
                        )
        
        self.consumer.assign(partitions)
        while True:
            message = self.consumer.poll(0.01)

            if message is None:
                continue
            elif message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    console_logger.error("Error occurred: End of partition")
                else:
                    console_logger.error(
                        "Error occurred: {}".format(message.error().str())
                    )
            else:
               
                try:
                    data = json.loads(message.value())
                    
                    
                    data["data"]["timeStamp"][f"usecaseIn"] = datetime.datetime.utcnow().strftime("%d-%m-%Y %H:%M:%S.%f")
                    func(**data["data"])
                except Exception as e:
                    
                    console_logger.error(f"Error processing message: {e}")
                del data