# csv_to_kafka_producer.py

from kafka import KafkaProducer
import json
import time
import pandas as pd
import os
import sys

# Append the ingestion path to import the cleaner
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'scripts')))
from ingestion.data_ingestion import read_and_clean_csv

def produce_messages_from_csv(file_path, topic_name='aqi_topic', kafka_server='localhost:9092', delay=1):
    # Load and clean data
    df = read_and_clean_csv(file_path)
    if df is None:
        print("Failed to load data")
        return

    # Kafka producer setup
    producer = KafkaProducer(
        bootstrap_servers=kafka_server,
        value_serializer=lambda x: json.dumps(x).encode('utf-8')
    )

    print(f"Sending data to Kafka topic: {topic_name}")
    for _, row in df.iterrows():
        message = row.to_dict()
        producer.send(topic_name, value=message)
        print(f"Sent: {message}")
        time.sleep(delay)

    producer.flush()
    print("Finished sending data.")

if __name__ == "__main__":
    csv_path = os.path.join("data", "Indian_Airquality.csv")
    produce_messages_from_csv(csv_path)
