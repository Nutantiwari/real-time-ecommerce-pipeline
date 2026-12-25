import argparse
import json
import random
import time
import uuid
from datetime import datetime
from pathlib import Path
from kafka import KafkaConsumer, KafkaProducer

BOOTSTRAP_SERVERS = "localhost:9092"
ORDERS_TOPIC = "ecommerce-orders"
PAYMENTS_TOPIC = "ecommerce-payments"
DLQ_TOPIC = "dead-letter-orders"

PRODUCTS = [
    {"product": "Laptop", "price": 55000},
    {"product": "Mobile", "price": 20000},
    {"product": "Headphones", "price": 2000},
    {"product": "Keyboard", "price": 1500},
    {"product": "Mouse", "price": 800},
]


def make_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def generate_order() -> dict:
    item = random.choice(PRODUCTS)
    return {
        "event_id": str(uuid.uuid4()),
        "order_id": str(uuid.uuid4()),
        "customer_id": random.randint(1000, 9999),
        "product": item["product"],
        "quantity": random.randint(1, 5),
        "price": item["price"],
        "payment_status": random.choice(["SUCCESS", "FAILED", "PENDING"]),
        "event_time": datetime.now().isoformat(),
    }


def send_from_file(file_path: Path) -> None:
    producer = make_producer()
    count = 0
    with file_path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            order = json.loads(line)
            producer.send(ORDERS_TOPIC, order)
            count += 1
    producer.flush()
    producer.close()
    print(f"Sent {count} orders from {file_path} -> {ORDERS_TOPIC}")


def stream_live(interval: float = 2.0, limit: int = 0) -> None:
    producer = make_producer()
    sent = 0
    try:
        while limit == 0 or sent < limit:
            order = generate_order()
            producer.send(ORDERS_TOPIC, order)
            producer.flush()
            sent += 1
            print(f"[{sent}] {order['order_id']} | {order['product']} | {order['payment_status']}")
            time.sleep(interval)
    except KeyboardInterrupt:
        print("\nStopped live producer.")
    finally:
        producer.close()


def route_orders(group_id: str = "main-router-group") -> None:
    consumer = KafkaConsumer(
        ORDERS_TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=group_id,
        auto_offset_reset="earliest",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )
    producer = make_producer()
    try:
        for msg in consumer:
            order = msg.value
            status = order.get("payment_status")
            target = PAYMENTS_TOPIC if status == "SUCCESS" else DLQ_TOPIC
            producer.send(target, order)
            producer.flush()
            print(f"Routed {order.get('order_id')} ({status}) -> {target}")
    except KeyboardInterrupt:
        print("\nStopped router.")
    finally:
        consumer.close()
        producer.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="E-Commerce Kafka pipeline entrypoint")
    sub = parser.add_subparsers(dest="mode", required=True)

    file_cmd = sub.add_parser("file", help="Send NDJSON orders file to Kafka")
    file_cmd.add_argument("--path", default="orders.json", help="Path to NDJSON file")

    live_cmd = sub.add_parser("live", help="Generate and stream live orders")
    live_cmd.add_argument("--interval", type=float, default=2.0, help="Seconds between events")
    live_cmd.add_argument("--limit", type=int, default=0, help="0 for infinite")

    route_cmd = sub.add_parser("route", help="Route orders to payments or DLQ")
    route_cmd.add_argument("--group", default="main-router-group", help="Consumer group id")

    args = parser.parse_args()
    if args.mode == "file":
        send_from_file(Path(args.path))
    elif args.mode == "live":
        stream_live(interval=args.interval, limit=args.limit)
    elif args.mode == "route":
        route_orders(group_id=args.group)


if __name__ == "__main__":
    main()

