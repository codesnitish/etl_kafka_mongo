import os

class Config:
    # Kafka Settings
    KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "ad.raw.events")
    KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "etl_consumer_group")

    # MongoDB Settings
    MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
    MONGO_DB = os.getenv("MONGO_DB", "ad_events_db")
    MONGO_COLLECTION = os.getenv("MONGO_COLLECTION", "ad_events")

    # ETL batch settings
    BATCH_SIZE = int(os.getenv("BATCH_SIZE", 100))
    BATCH_FLUSH_INTERVAL = int(os.getenv("BATCH_FLUSH_INTERVAL", 5))
