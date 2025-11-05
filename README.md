# Air Quality CDC Pipeline

A real-time Change Data Capture (CDC) pipeline that processes air quality data from MongoDB through Kafka to Cassandra, with monitoring via Airflow and visualization in Grafana.

## Architecture

```
MongoDB → Debezium → Kafka → Stream Processor → Cassandra
                ↓
            Airflow DAGs → Grafana Dashboard
```

### Components

- **MongoDB**: Source database with air quality measurements
- **Debezium**: CDC connector that captures MongoDB changes
- **Kafka**: Message broker for streaming data
- **Cassandra**: Data warehouse for analytics
- **Airflow**: Workflow orchestration and monitoring
- **Grafana**: Data visualization and dashboards

## Prerequisites

- Docker and Docker Compose
- Python 3.11+ with uv package manager
- Make (optional, for convenience commands)

## Quick Start

1. **Start all services:**
   ```bash
   docker-compose up -d
   ```

2. **Wait for services to be healthy** (check with `docker ps`)

3. **Create Debezium connector:**
   ```bash
   curl -X POST -H "Content-Type: application/json" \
     http://localhost:8083/connectors \
     -d '{
       "name": "mongo-connector",
       "config": {
         "connector.class": "io.debezium.connector.mongodb.MongoDbConnector",
         "mongodb.connection.string": "mongodb://mongo:27017/?replicaSet=rs0",
         "topic.prefix": "air_quality",
         "database.include.list": "air_quality",
         "collection.include.list": "air_quality.air_quality_.*"
       }
     }'
   ```

4. **Run the data pipeline:**
   ```bash
   # Generate sample air quality data
   uv run data_pipeline.py
   
   # Process CDC events from MongoDB to Kafka
   uv run mongodb_stream_processor.py
   
   # Process Kafka messages to Cassandra
   uv run dags/debz_kafka_cassandra_processor.py
   ```

## Services & Ports

| Service | Port | Description |
|---------|------|-------------|
| MongoDB | 27017 | Source database |
| Kafka | 9092 | Message broker |
| Debezium | 8083 | CDC connector management |
| Cassandra | 9042 | Data warehouse |
| Airflow Webserver | 8080 | Workflow UI |
| Grafana | 3000 | Visualization dashboard |

## Project Structure

```
├── data_pipeline.py              # Main data generation pipeline
├── mongodb_stream_processor.py   # MongoDB → Kafka CDC processor
├── dags/
│   └── debz_kafka_cassandra_processor.py  # Kafka → Cassandra processor
├── pipelines/
│   ├── weather_collector.py      # Weather data collection
│   ├── database_handler.py       # MongoDB operations
│   ├── city_coordinates.py       # City location data
│   └── cdc_stream_processor.py   # Containerized CDC processor
├── docker-compose.yml            # Service orchestration
├── Dockerfile.stream_processor   # Container definition
└── debezium-plugins/             # Debezium MongoDB connector
```

## Data Flow

1. **Data Generation**: `data_pipeline.py` creates sample air quality measurements for multiple cities and stores them in MongoDB collections (one per city).

2. **Change Capture**: Debezium monitors MongoDB for any changes (inserts, updates, deletes) and publishes them as events to Kafka topics.

3. **Stream Processing**: `mongodb_stream_processor.py` provides an alternative MongoDB change stream watcher that publishes to Kafka.

4. **Data Warehousing**: `debz_kafka_cassandra_processor.py` consumes Kafka messages and stores them in Cassandra for analytics.

5. **Monitoring**: Airflow DAGs can be created to monitor pipeline health and Grafana provides visualization.

## Data Schema

### MongoDB Collections
Each city has its own collection with the following schema:
```json
{
  "_id": ObjectId,
  "town": "CityName",
  "longitude": number,
  "latitude": number,
  "timezone": "string",
  "elevation": number,
  "time": ISODate,
  "pm2_5": number,
  "pm10": number,
  "ozone": number,
  "carbon_monoxide": number,
  "nitrogen_dioxide": number,
  "sulphur_dioxide": number,
  "uv_index": number,
  "createdAt": ISODate,
  "updatedAt": ISODate
}
```

### Cassandra Table
```sql
CREATE TABLE measurements (
    town text,
    day text,
    time timestamp,
    pm2_5 double,
    pm10 double,
    ozone double,
    carbon_monoxide double,
    nitrogen_dioxide double,
    sulphur_dioxide double,
    uv_index double,
    longitude double,
    latitude double,
    timezone text,
    createdAt timestamp,
    updatedAt timestamp,
    PRIMARY KEY (town, day, time)
);
```

## Development

### Adding New Cities
1. Update `pipelines/city_coordinates.py` with new city coordinates
2. The pipeline will automatically create new collections for each city

### Monitoring
- **Airflow**: http://localhost:8080 (admin/admin)
- **Grafana**: http://localhost:3000 (admin/admin)
- **Kafka Topics**: Use `kafka-console-consumer` to inspect messages
- **Debezium**: http://localhost:8083/connectors to view connector status

### Troubleshooting

1. **Debezium connector not working**: Check MongoDB replica set status
   ```bash
   docker exec mongo mongosh --eval 'rs.status()'
   ```

2. **Kafka messages not appearing**: Verify connector configuration and topic creation
   ```bash
   docker exec kafka kafka-topics --list
   ```

3. **Cassandra connection issues**: Check keyspace and table creation
   ```bash
   docker exec cassandra cqlsh -e "DESCRIBE KEYSPACES;"
   ```

## Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `MONGO_HOST` | localhost | MongoDB host |
| `KAFKA_BOOTSTRAP_SERVERS` | localhost:9092 | Kafka bootstrap servers |
| `CASSANDRA_HOST` | 127.0.0.1 | Cassandra host |
| `CASSANDRA_KEYSPACE` | air_quality | Cassandra keyspace |

## License

This project is for educational and demonstration purposes.