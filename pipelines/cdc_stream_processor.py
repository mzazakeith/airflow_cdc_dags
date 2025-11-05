from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaError
from cassandra.cluster import Cluster
from confluent_kafka.admin import AdminClient
from dateutil.parser import isoparse
import logging
import json
import re

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Kafka config
import os
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC_PATTERN = r"^air_quality\.air_quality\.air_quality_.*"

# Cassandra config
CASSANDRA_HOSTS = [os.getenv("CASSANDRA_HOST", "127.0.0.1")]
KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "air_quality")

# Get all topics matching using regex pattern
admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
metadata = admin.list_topics(timeout=10)
matching_topics = [t for t in metadata.topics.keys() if re.match(KAFKA_TOPIC_PATTERN, t)]

if not matching_topics:
    raise RuntimeError("❌ No matching topics found! Check Debezium output topics or regex pattern.")

logger.info(f"Subscribing to topics: {matching_topics}")

subscriber = Consumer({
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "group.id": "air_quality_consumer",
    "auto.offset.reset": "earliest",
})

subscriber.subscribe(matching_topics)

cluster = Cluster(CASSANDRA_HOSTS)
db_connection = cluster.connect(KEYSPACE)

insert_cql = """
INSERT INTO measurements (
    town, day, time, pm2_5, pm10, ozone, carbon_monoxide,
    nitrogen_dioxide, sulphur_dioxide, uv_index,
    longitude, latitude, timezone, createdAt, updatedAt
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""
cached_statement = db_connection.prepare(insert_cql)

logger.info("Debezium Kafka → Cassandra processor started...")


def convert_timestamp(value):
    if isinstance(value, dict) and "$date" in value:
        raw = value["$date"]
        if isinstance(raw, (int, float)):
            return datetime.fromtimestamp(raw / 1000, tz=timezone.utc)
        return isoparse(str(raw))
    elif isinstance(value, (int, float)):
        return datetime.fromtimestamp(value / 1000, tz=timezone.utc)
    elif value:
        return isoparse(str(value))
    return None

try:
    while True:
        msg = subscriber.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                logger.error(f"Kafka error: {msg.error()}")
            continue

        try:
            payload = json.loads(msg.value().decode("utf-8"))
            outer = payload.get("payload", payload)
            after_data = outer.get("after")

            if not after_data:
                continue

            if isinstance(after_data, str):
                rec = json.loads(after_data)
            else:
                rec = after_data

            time_field = rec.get("time")
            
            if isinstance(time_field, dict) and "$date" in time_field:
                raw_date = time_field["$date"]
                if isinstance(raw_date, (int, float)):
                    dt = datetime.fromtimestamp(raw_date / 1000, tz=timezone.utc)
                else:
                    dt = isoparse(str(raw_date))
            elif isinstance(time_field, (int, float)):
                dt = datetime.fromtimestamp(time_field / 1000, tz=timezone.utc)
            else:
                dt = isoparse(str(time_field))
            
            day = dt.date().isoformat()

            created_at = rec.get("createdAt")
            updated_at = rec.get("updatedAt")
            
            created_at_val = convert_timestamp(rec.get("createdAt"))
            updated_at_val = convert_timestamp(rec.get("updatedAt"))

            params = (
                rec.get("town"),
                day,
                dt,
                rec.get("pm2_5"),
                rec.get("pm10"),
                rec.get("ozone"),
                rec.get("carbon_monoxide"),
                rec.get("nitrogen_dioxide"),
                rec.get("sulphur_dioxide"),
                rec.get("uv_index"),
                rec.get("longitude"),
                rec.get("latitude"),
                rec.get("timezone"),
                created_at_val,
                updated_at_val,
            )

            db_connection.execute(cached_statement, params)
            logger.info(f"✅ Inserted CDC measurement for {rec.get('town')}")

        except Exception as e:
            logger.exception(f"Error processing message: {e}")

except KeyboardInterrupt:
    logger.info("🛑 Stopping consumer...")

finally:
    subscriber.close()
