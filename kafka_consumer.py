# kafka_consumer.py
from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    'aqi_topic',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

print("Listening for messages...")

for message in consumer:
    print("Received:", message.value)
