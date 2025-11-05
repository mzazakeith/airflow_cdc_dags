from typing import List, Dict, Any, Optional
from datetime import datetime
import logging
import pymongo
import os

logger = logging.getLogger(__name__)

MONGO_DB = "air_quality"
MONGO_HOST = os.getenv("MONGO_HOST", "localhost")
MONGO_PORT = int(os.getenv("MONGO_PORT", "27017"))
print(f"DEBUG: MONGO_HOST={MONGO_HOST}, MONGO_PORT={MONGO_PORT}")

MAX_DOCS_PER_TOWN = 3000
MAX_COLLECTION_SIZE_MB = 50


class DatabaseHandler:
    def __init__(self, data: List[Dict[str, Any]]):
        self.data = data
        self.client = pymongo.MongoClient(f"mongodb://{MONGO_HOST}:{MONGO_PORT}/?directConnection=true")
        self.db = self.client[MONGO_DB]

    def _generate_collection_id(self, town: str) -> str:
        return f"air_quality_{town.lower().replace(' ', '_')}"

    def _apply_metadata(self, record: Dict[str, Any], is_update: bool = False) -> Dict[str, Any]:
        now = datetime.utcnow()
        if not is_update:
            record["createdAt"] = now
        record["updatedAt"] = now
        return record

    def _setup_collection(self, collection_name: str):
        if collection_name not in self.db.list_collection_names():
            logger.info(f"Creating capped collection '{collection_name}'...")
            self.db.create_collection(
                collection_name,
                capped=True,
                size=MAX_COLLECTION_SIZE_MB * 1024 * 1024,
                max=MAX_DOCS_PER_TOWN
            )
        else:
            logger.debug(f"Collection '{collection_name}' already exists")

    def _create_indexes(self, collection):
        collection.create_index([("time", pymongo.ASCENDING)])
        collection.create_index([("town", pymongo.ASCENDING)])
        collection.create_index([("time", pymongo.DESCENDING), ("town", pymongo.ASCENDING)])

    def persist_records(self):
        logger.info("Loading data into MongoDB (per-town collections)...")

        for record in self.data:
            town_name = record.get("town")
            if not town_name:
                logger.warning("Skipped record with missing town name.")
                continue

            collection_name = self._generate_collection_id(town_name)
            self._setup_collection(collection_name)
            collection = self.db[collection_name]
            self._create_indexes(collection)

            measurements = record.get("measurements", [])
            docs_to_insert = []
            for measurement in measurements:
                doc = {
                    "town": town_name,
                    "longitude": record.get("longitude"),
                    "latitude": record.get("latitude"),
                    "timezone": record.get("timezone"),
                    "elevation": record.get("elevation"),
                    **measurement,
                }
                docs_to_insert.append(self._apply_metadata(doc))

            if docs_to_insert:
                try:
                    collection.insert_many(docs_to_insert, ordered=False)
                    logger.info(f"Inserted {len(docs_to_insert)} measurements into '{collection_name}'")
                except Exception as e:
                    logger.error(f"Error inserting into '{collection_name}': {e}")
            else:
                logger.warning(f"No measurements found for town: {town_name}")

        # self.client.close()
        logger.info("MongoDB ingestion complete.")

    def get_measurements_by_town(self, town: str, start_time: Optional[datetime] = None, end_time: Optional[datetime] = None, limit: int = 100,) -> List[Dict[str, Any]]:
        
        collection_name = self._generate_collection_id(town)
        self._setup_collection(collection_name)
        collection = self.db[collection_name]
        self._create_indexes(collection)

        query = {}
        if start_time and end_time:
            query["time"] = {"$gte": start_time.isoformat(), "$lte": end_time.isoformat()}

        cursor = collection.find(query).sort("time", -1).limit(limit)
        results = list(cursor)
        logger.info(f"Fetched {len(results)} records from '{collection_name}'")
        return results
