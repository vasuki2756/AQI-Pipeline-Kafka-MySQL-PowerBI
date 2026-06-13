# AQI Pipeline — Kafka + MySQL + PowerBI

Real-time Air Quality Index (AQI) data pipeline: CSV → Kafka → MySQL → Power BI.

## Architecture

```
Indian_Airquality.csv
        ↓
  data_ingestion.py   (clean & standardize columns)
        ↓
  csv_to_kafka_producer.py / kafka_producer.py   (publish to Kafka topic)
        ↓
         Kafka (aqi_topic)
        ↓
  data_processor.py   (consume & insert into MySQL)
        ↓
         MySQL (aqi_db.aqi_data)
        ↓
         Power BI (dashboard)
```

## Quick Start

1. **Start infrastructure**
   ```bash
   docker-compose up -d
   ```

2. **Install dependencies**
   ```bash
   pip install -r requirements.txt
   ```

3. **Run producer** (CSV → Kafka)
   ```bash
   python ingestion/csv_to_kafka_producer.py
   ```

4. **Run consumer** (Kafka → MySQL)
   ```bash
   python ingestion/data_processor.py
   ```

5. **Connect Power BI** to MySQL (`localhost:3306`, database `aqi_db`) and build dashboards.

## Files

| File | Purpose |
|------|---------|
| `ingestion/data_ingestion.py` | CSV loading & column cleaning |
| `ingestion/kafka_producer.py` | Simple Kafka producer |
| `ingestion/csv_to_kafka_producer.py` | Kafka producer using data_ingestion |
| `ingestion/data_processor.py` | Kafka consumer → MySQL writer |
| `kafka_consumer.py` | Basic Kafka consumer (debug) |
| `docker-compose.yml` | Zookeeper + Kafka + MySQL |
| `requirements.txt` | Python dependencies |
| `data/Indian_Airquality.csv` | Source dataset |
