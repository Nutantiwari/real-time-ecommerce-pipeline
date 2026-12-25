import json
import os
from kafka import KafkaConsumer
import psycopg2

BOOTSTRAP_SERVERS = "localhost:9092"
PAYMENTS_TOPIC = "ecommerce-payments"

PG_HOST = os.getenv("PG_HOST", "localhost")
PG_PORT = int(os.getenv("PG_PORT", "5432"))
PG_DB = os.getenv("PG_DB", "ecommerce_db")
PG_USER = os.getenv("PG_USER", "postgres")
PG_PASSWORD = os.getenv("PG_PASSWORD", "YOUR_POSTGRES_PASSWORD")


def main() -> None:
    conn = psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
    )
    conn.autocommit = False

    consumer = KafkaConsumer(
        PAYMENTS_TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id="postgres-payments-sink",
        auto_offset_reset="earliest",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )

    insert_sql = """
        INSERT INTO successful_payments (
            order_id, event_id, customer_id, product,
            quantity, price, total_amount, payment_status, event_time
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (order_id) DO NOTHING;
    """

    try:
        with conn.cursor() as cur:
            for msg in consumer:
                o = msg.value
                qty = int(o["quantity"])
                price = float(o["price"])
                total_amount = qty * price

                cur.execute(
                    insert_sql,
                    (
                        o["order_id"],
                        o["event_id"],
                        int(o["customer_id"]),
                        o["product"],
                        qty,
                        price,
                        total_amount,
                        o["payment_status"],
                        o["event_time"],
                    ),
                )
                conn.commit()
                print(f"Saved {o['order_id']} | {o['product']} | total={total_amount}")
    except KeyboardInterrupt:
        print("\nStopped PostgreSQL sink.")
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()
