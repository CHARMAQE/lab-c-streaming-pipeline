import json
import random
import time
from datetime import datetime, timezone
from kafka import KafkaProducer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "orders"

PRODUCT_IDS = [f"P{i}" for i in range(1, 11)]
USER_IDS = [f"U{i}" for i in range(1, 21)]
CURRENCIES = ["MAD", "EUR", "USD"]

def create_order_event() -> dict:
    order_id = f"O{random.randint(100000, 999999)}"
    user_id = random.choice(USER_IDS)
    product_id = random.choice(PRODUCT_IDS)
    amount = round(random.uniform(10, 800), 2)
    currency = random.choice(CURRENCIES)
    if random.random() < 0.05:
        amount = -abs(amount)
    event_time = datetime.now(timezone.utc).isoformat()
    return {
        "order_id": order_id,
        "user_id": user_id,
        "product_id": product_id,
        "amount": amount,
        "currency": currency,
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
            event = create_order_event()
            producer.send(TOPIC, value=event)
            print("Sent order:", event)
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("Stopping orders producer...")
    finally:
        producer.flush()
        producer.close()

if __name__ == "__main__":
    main()
