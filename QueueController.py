from kafka import KafkaProducer, KafkaConsumer, TopicPartition
import json

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

consumer = KafkaConsumer(
    bootstrap_servers=['localhost:9092'],
    group_id=None,
    enable_auto_commit=False
)

def send_message(topic: str, message: str) -> None:
    producer.send(topic, message)

def flush_producer() -> None:
    producer.flush()

def get_topic_count(topic: str) -> int:
    partitions = consumer.partitions_for_topic(topic)
    total_messages = 0
    for p in partitions:
        tp = TopicPartition(topic, p)
        consumer.assign([tp])
        end_offset = consumer.end_offsets([tp])[tp]
        beginning_offset = consumer.beginning_offsets([tp])[tp]
        total_messages += (end_offset - beginning_offset)
        consumer.close()
    return total_messages