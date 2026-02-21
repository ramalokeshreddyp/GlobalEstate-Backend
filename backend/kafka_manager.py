import json
import logging
from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import KafkaError
from config import settings
from database import db
from datetime import datetime
import threading
import time

logger = logging.getLogger(__name__)


class KafkaManager:
    def __init__(self):
        self.producer = None
        self.consumer = None
        self.consumer_thread = None
        self.running = False
        self._last_consumed_timestamp = None

    def init_producer(self):
        """Initialize Kafka producer with retry logic"""
        max_retries = 10
        retry_count = 0
        while retry_count < max_retries:
            try:
                self.producer = KafkaProducer(
                    bootstrap_servers=settings.kafka_broker,
                    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                    acks='all',
                    retries=3
                )
                logger.info("Kafka producer initialized successfully")
                return
            except KafkaError as e:
                retry_count += 1
                logger.warning(f"Failed to connect to Kafka (attempt {retry_count}/{max_retries}): {e}")
                time.sleep(5)
        
        logger.error("Failed to initialize Kafka producer after maximum retries")

    def init_consumer(self):
        """Initialize Kafka consumer with retry logic"""
        max_retries = 10
        retry_count = 0
        while retry_count < max_retries:
            try:
                self.consumer = KafkaConsumer(
                    settings.kafka_topic,
                    bootstrap_servers=settings.kafka_broker,
                    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                    group_id=f'property-consumer-{settings.region}',
                    auto_offset_reset='earliest',
                    enable_auto_commit=True
                )
                logger.info("Kafka consumer initialized successfully")
                return
            except KafkaError as e:
                retry_count += 1
                logger.warning(f"Failed to connect to Kafka consumer (attempt {retry_count}/{max_retries}): {e}")
                time.sleep(5)
        
        logger.error("Failed to initialize Kafka consumer after maximum retries")

    def publish_update(self, property_data: dict):
        """Publish a property update to Kafka"""
        if not self.producer:
            self.init_producer()
        
        try:
            # Convert datetime and Decimal to JSON-serializable types
            from decimal import Decimal
            message = property_data.copy()
            if isinstance(message.get('updated_at'), datetime):
                message['updated_at'] = message['updated_at'].isoformat()
            # Convert Decimal to float
            for key, value in message.items():
                if isinstance(value, Decimal):
                    message[key] = float(value)
            
            future = self.producer.send(settings.kafka_topic, value=message)
            future.get(timeout=10)
            logger.info(f"Published update for property {property_data['id']} to Kafka")
        except Exception as e:
            logger.error(f"Failed to publish message to Kafka: {e}")
            raise

    def consume_updates(self):
        """Consume property updates from Kafka (runs in background thread)"""
        if not self.consumer:
            self.init_consumer()
        
        logger.info(f"Starting Kafka consumer for region {settings.region}")
        self.running = True
        
        for message in self.consumer:
            if not self.running:
                break
            
            try:
                property_data = message.value
                
                # Only process messages from other regions
                if property_data.get('region_origin') == settings.region:
                    logger.debug(f"Skipping message from own region: {property_data['id']}")
                    continue
                
                logger.info(f"Received update for property {property_data['id']} from region {property_data['region_origin']}")
                
                # Convert ISO format timestamp back to datetime
                if isinstance(property_data.get('updated_at'), str):
                    property_data['updated_at'] = datetime.fromisoformat(property_data['updated_at'].replace('Z', '+00:00'))
                
                # Apply the update to local database
                result = db.apply_replication_update(property_data)
                
                if result:
                    logger.info(f"Applied replicated update for property {property_data['id']}")
                    self._last_consumed_timestamp = property_data.get('updated_at')
                else:
                    logger.debug(f"Skipped replicated update for property {property_data['id']} (older version)")
                
            except Exception as e:
                logger.error(f"Error processing Kafka message: {e}", exc_info=True)

    def start_consumer(self):
        """Start the consumer in a background thread"""
        self.consumer_thread = threading.Thread(target=self.consume_updates, daemon=True)
        self.consumer_thread.start()
        logger.info("Kafka consumer thread started")

    def stop_consumer(self):
        """Stop the consumer thread"""
        self.running = False
        if self.consumer:
            self.consumer.close()
        logger.info("Kafka consumer stopped")

    def get_replication_lag(self):
        """Calculate replication lag in seconds"""
        if not self._last_consumed_timestamp:
            return 0.0

        latest_timestamp = self._last_consumed_timestamp
        now = datetime.now(latest_timestamp.tzinfo) if latest_timestamp.tzinfo else datetime.now()
        lag = (now - latest_timestamp).total_seconds()
        return max(0.0, lag)


kafka_manager = KafkaManager()
