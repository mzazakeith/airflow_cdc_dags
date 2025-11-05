from confluent_kafka import Consumer
from cassandra.cluster import Cluster
from dateutil.parser import isoparse
import os
import logging
from bson import json_util

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP = "localhost:9092"
KAFKA_TOPIC = "air_quality_raw"

# Cassandra
CASSANDRA_HOSTS = ["127.0.0.1"]
KEYSPACE = "air_quality"

subscriber_config = {
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "group.id": "air_quality_consumer",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": True,
    "session.timeout.ms": 6000,
}

subscriber = Consumer(subscriber_config)
subscriber.subscribe([KAFKA_TOPIC])  # ✅ subscribe to topic here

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

logger.info("Subscriber started. Waiting for Kafka messages...")

try:
    while True:
        msg = subscriber.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            logger.error(f"Kafka error: {msg.error()}")
            continue

        try:
            rec = json_util.loads(msg.value().decode("utf-8"))
            time_iso = rec.get("time")
            dt = isoparse(time_iso) if isinstance(time_iso, str) else time_iso
            day = dt.date().isoformat()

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
                rec.get("createdAt"),
                rec.get("updatedAt"),
            )
            db_connection.execute(cached_statement, params)
            logger.info(f"Inserted measurement for {rec.get('town')} @ {time_iso}")

        except Exception as e:
            logger.exception(f"Error while writing to Cassandra: {e}")

except KeyboardInterrupt:
    logger.info("Stopping consumer...")

finally:
    subscriber.close()
