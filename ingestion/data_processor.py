# data_processor.py

import json
from kafka import KafkaConsumer
import mysql.connector # type: ignore
import time

# MySQL config
db_config = {
    'host': 'localhost',
    'user': 'root',
    'password': 'vasu27',
    'database': 'aqi_db'
}

# Create MySQL table (run once or wrap in logic)
def create_table(cursor):
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS aqi_data (
            id INT AUTO_INCREMENT PRIMARY KEY,
            state VARCHAR(100),
            location VARCHAR(255),
            type VARCHAR(100),
            year INT,
            so2 FLOAT,
            no2 FLOAT,
            rspm FLOAT,
            so2_no2 FLOAT
        )
    """)


def insert_data(cursor, data):
    query = """
        INSERT INTO aqi_data (state, location, type, year, so2, no2, rspm, so2_no2)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
    """
    values = (
        data.get('state'),
        data.get('location'),
        data.get('type'),
        int(float(data.get('year', 0))),
        float(data.get('so2', 0)),
        float(data.get('no2', 0)),
        float(data.get('rspm', 0)),
        float(data.get('so2_no2', 0))
    )
    cursor.execute(query, values)

# Kafka consumer setup
consumer = KafkaConsumer(
    'aqi_topic',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    group_id='aqi-group',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

# Connect to MySQL
conn = mysql.connector.connect(**db_config)
cursor = conn.cursor()
create_table(cursor)

print("Listening to Kafka topic and storing to MySQL...")

for message in consumer:
    try:
        data = message.value
        print("Received:", data)
        insert_data(cursor, data)
        conn.commit()
    except Exception as e:
        print("Error inserting data:", e)

# You can close conn/cursor if you want after breaking the loop
