
import json
import random
import time
from datetime import datetime, timezone
from kafka import KafkaProducer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "clicks"

PRODUCT_IDS = [f"P{i}" for i in range(1, 11)]
USER_IDS = [f"U{i}" for i in range(1, 21)]
PAGES = ["HOME", "SEARCH", "PRODUCT_DETAIL", "CART", "CHECKOUT"]

def create_click_event() -> dict:
    click_id = f"C{random.randint(100000, 999999)}"
    user_id = random.choice(USER_IDS)
    product_id = random.choice(PRODUCT_IDS)
    page = random.choice(PAGES)
    event_time = datetime.now(timezone.utc).isoformat()
    return {
        "click_id": click_id,
        "user_id": user_id,
        "product_id": product_id,
        "page": page,
        "event_time": event_time
    }

def main():
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )
    print(f"Sending events to topic '{TOPIC}'...")
    try:
        while True:
            event = create_click_event()
            producer.send(TOPIC, value=event)
            print("Sent click:", event)
            time.sleep(0.3)
    except KeyboardInterrupt:
        print("Stopping clicks producer...")
    finally:
        producer.flush()
        producer.close()

if __name__ == "__main__":
    main()
