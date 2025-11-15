import time
import json
import logging
import signal
import sys
from pymongo import MongoClient
from kafka import KafkaConsumer

class Config:
    KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
    KAFKA_TOPIC = "ad.raw.events"
    KAFKA_GROUP_ID = "ad_etl_group"

    MONGO_URI = "mongodb://localhost:27017/"
    MONGO_USERNAME = "root"
    MONGO_PASSWORD = "example"
    MONGO_DB = "ad_events"
    MONGO_COLLECTION = "clean_ad_events"
    MONGO_AUTH_SOURCE = "admin"

    BATCH_SIZE = 20
    BATCH_FLUSH_INTERVAL = 10

def get_logger(name):
    logger = logging.getLogger(name)
    logger.setLevel(logging.INFO)
    handler = logging.StreamHandler()
    formatter = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
    handler.setFormatter(formatter)
    logger.addHandler(handler)
    return logger

class KafkaMessageConsumer:
    def __init__(self, bootstrap_servers, topic, group_id):
        self.topic = topic
        self.bootstrap = bootstrap_servers
        self.consumer = KafkaConsumer(
            topic,
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            auto_offset_reset="earliest",
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            enable_auto_commit=True,
        )

    def poll_message(self):
        msg_pack = self.consumer.poll(timeout_ms=500)
        for _, messages in msg_pack.items():
            for m in messages:
                return m.value
        return None
    
    def close(self):
        self.consumer.close()

class MongoStorage:
    def __init__(self, uri, username, password, auth_source, db_name, collection_name, logger):
        self.logger = logger
        try:
            self.client = MongoClient(
                uri,
                username=username,
                password=password,
                authSource=auth_source,
                serverSelectionTimeoutMS=5000,
                directConnection=True
            )
            self.client.server_info()
            self.db = self.client[db_name]
            self.collection = self.db[collection_name]
            self.logger.info("MongoDB connection established")
        except Exception as e:
            self.logger.error(f"Failed to connect to MongoDB: {e}")
            raise

    def insert_batch(self, docs):
        if docs:
            try:
                result = self.collection.insert_many(docs)
                self.logger.info(f"Inserted {len(result.inserted_ids)} documents to MongoDB")
            except Exception as e:
                self.logger.error(f"Failed to insert batch: {e}")
                raise
    
    def close(self):
        self.client.close()

class BatchProcessor:
    def __init__(self, batch_size, flush_interval):
        self.batch_size = batch_size
        self.flush_interval = flush_interval
        self.batch = []
        self.last_flush = time.time()

    def add(self, item):
        self.batch.append(item)

    def should_flush(self):
        return len(self.batch) >= self.batch_size or (time.time() - self.last_flush) >= self.flush_interval

    def flush(self, storage):
        if self.batch:
            storage.insert_batch(self.batch)
            self.batch = []
            self.last_flush = time.time()

    def try_flush(self, storage):
        if self.should_flush():
            self.flush(storage)

def clean_event(event):
    try:
        cleaned = {
            "timestamp": event.get("timestamp"),
            "event_id": int(event.get("event_id", 0)),
            "level": event.get("level", "").strip(),
            "user": event.get("user", "").lower(),
            "domain": event.get("domain"),
            "computer": event.get("computer"),
            "source_ip": event.get("source_ip"),
            "description": event.get("description"),
        }
        return cleaned
    except Exception as e:
        return None

def transform_event(event):
    event["is_admin"] = "admin" in event["user"]
    event["login_success"] = event["event_id"] == 4624
    event["login_failed"] = event["event_id"] == 4625
    event["account_created"] = event["event_id"] == 4720
    event["account_deleted"] = event["event_id"] == 4726
    return event

shutdown_flag = False

def signal_handler(sig, frame):
    global shutdown_flag
    print("\nShutdown signal received. Finishing current batch...")
    shutdown_flag = True

def main():
    global shutdown_flag
    
    logger = get_logger("etl-main")
    logger.info("Starting ETL Pipeline...")

    config = Config()

    logger.info(f"Kafka Bootstrap: {config.KAFKA_BOOTSTRAP_SERVERS}")
    logger.info(f"Kafka Topic: {config.KAFKA_TOPIC}")
    logger.info(f"MongoDB URI: {config.MONGO_URI}")

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    consumer = None
    mongo = None

    try:
        consumer = KafkaMessageConsumer(
            bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
            topic=config.KAFKA_TOPIC,
            group_id=config.KAFKA_GROUP_ID
        )
        logger.info("Kafka consumer initialized")

        mongo = MongoStorage(
            uri=config.MONGO_URI,
            username=config.MONGO_USERNAME,
            password=config.MONGO_PASSWORD,
            auth_source=config.MONGO_AUTH_SOURCE,
            db_name=config.MONGO_DB,
            collection_name=config.MONGO_COLLECTION,
            logger=logger
        )

        batcher = BatchProcessor(
            batch_size=config.BATCH_SIZE,
            flush_interval=config.BATCH_FLUSH_INTERVAL
        )

        logger.info("ETL Pipeline is running and waiting for Kafka messages...")

        empty_counter = 0

        while not shutdown_flag:
            try:
                msg = consumer.poll_message()

                if msg is None:
                    empty_counter += 1
                    if empty_counter % 20 == 0:
                        logger.info("Waiting for Kafka messages...")
                    batcher.try_flush(mongo)
                    time.sleep(0.5)
                    continue

                empty_counter = 0
                logger.info(f"Received event: {msg}")

                cleaned = clean_event(msg)
                if cleaned is None:
                    logger.warning("Skipping event due to cleaning failure")
                    continue

                logger.info(f"Cleaned event: {cleaned}")

                transformed = transform_event(cleaned)
                logger.info(f"Transformed event: {transformed}")

                batcher.add(transformed)

                if batcher.should_flush():
                    batcher.flush(mongo)

            except Exception as e:
                logger.error(f"Error in ETL loop: {e}", exc_info=True)
                time.sleep(2)

        logger.info("Flushing remaining batch before shutdown...")
        batcher.flush(mongo)
        logger.info("ETL Pipeline shutdown complete")

    except Exception as e:
        logger.error(f"Fatal error: {e}", exc_info=True)
        sys.exit(1)
    
    finally:
        if consumer:
            consumer.close()
            logger.info("Kafka consumer closed")
        if mongo:
            mongo.close()
            logger.info("MongoDB connection closed")

if __name__ == "__main__":
    main()