import json
import logging
import os
import time
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)

API_URL = os.getenv("API_URL", "https://dummyjson.com/carts/1")
FETCH_INTERVAL_SECONDS = int(os.getenv("FETCH_INTERVAL_SECONDS", "5"))
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "transaction-events")


def create_kafka_producer() -> KafkaProducer:
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda value: json.dumps(value).encode("utf-8"),
            )
            logging.info("Connected to Kafka at %s", KAFKA_BOOTSTRAP_SERVERS)
            return producer
        except NoBrokersAvailable:
            logging.warning("Kafka is not ready yet. Retrying in 5 seconds...")
            time.sleep(5)


def fetch_cart_data() -> dict | None:
    try:
        response = requests.get(API_URL, timeout=10)
        response.raise_for_status()
        return response.json()
    except requests.RequestException as error:
        logging.error("API request failed: %s", error)
        return None


def build_event(cart: dict) -> dict:
    return {
        "source_event_id": cart.get("id"),
        "user_id": cart.get("userId"),
        "total": cart.get("total"),
        "discounted_total": cart.get("discountedTotal"),
        "total_products": cart.get("totalProducts"),
        "total_quantity": cart.get("totalQuantity"),
        "source_url": API_URL,
        "fetched_at": datetime.now(timezone.utc).isoformat(),
    }


def send_event(producer: KafkaProducer, event: dict) -> None:
    try:
        producer.send(KAFKA_TOPIC, value=event)
        producer.flush()
        logging.info("Sent event to Kafka topic %s: %s", KAFKA_TOPIC, event)
    except KafkaError as error:
        logging.error("Failed to send event to Kafka: %s", error)


def main() -> None:
    logging.info("Starting producer. Fetching data from %s", API_URL)
    producer = create_kafka_producer()

    while True:
        cart = fetch_cart_data()
        if cart:
            event = build_event(cart)
            send_event(producer, event)

        time.sleep(FETCH_INTERVAL_SECONDS)


if __name__ == "__main__":
    main()