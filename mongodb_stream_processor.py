import logging
import pymongo
from confluent_kafka import Producer
from bson.json_util import dumps

logger = logging.getLogger(__name__)

MONGO_DB = "air_quality"
MONGO_HOST = "localhost"
MONGO_PORT = 27017

MONGO_URI = f"mongodb://{MONGO_HOST}:{MONGO_PORT}/{MONGO_DB}"
KAFKA_BOOTSTRAP = "localhost:9092"
KAFKA_TOPIC ="air_quality_raw"
DB_NAME = "air_quality"

client = pymongo.MongoClient(MONGO_URI)
db = client[DB_NAME]
producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})

def publish(change):
    try:
        doc = change.get("fullDocument") or change
        payload = dumps(doc)
        key = f"{doc.get('town')}|{doc.get('time')}"
        producer.produce(KAFKA_TOPIC, key=key.encode("utf-8"), value=payload)
        producer.poll(0)
    except Exception as e:
        logger.exception("Failed to publish change to Kafka: %s", e)

def watch_collections():
    # watch entire DB
    with client[DB_NAME].watch(full_document='updateLookup') as stream:
        for change in stream:
            publish(change)

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    logger.info("Starting MongoDB change stream watcher...")
    watch_collections()
