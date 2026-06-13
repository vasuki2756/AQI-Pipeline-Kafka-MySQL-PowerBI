# kafka_producer.py
from kafka import KafkaProducer
import json
import time
import pandas as pd

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

df = pd.read_csv('data/Indian_Airquality.csv')

for _, row in df.iterrows():
    data = row.to_dict()
    print("Sending:", data)
    producer.send('aqi_topic', value=data)
    time.sleep(1)

producer.flush()

print(f"Produced message to topic aqi_data: {data}")

