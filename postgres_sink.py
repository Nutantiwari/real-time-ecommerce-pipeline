import json
import os
import psycopg2
from psycopg2 import sql
from kafka import KafkaConsumer

PG_HOST = os.getenv("PG_HOST", "127.0.0.1")
PG_PORT = int(os.getenv("PG_PORT", "5432"))
PG_DB = os.getenv("PG_DB", "e-commerce DB")
PG_USER = os.getenv("PG_USER", "postgres")
PG_PASSWORD = os.getenv("PG_PASSWORD", "@Nutan2006")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "ecommerce-events")
KAFKA_GROUP = os.getenv("KAFKA_GROUP_ID", "ecommerce-pg-sink")


def ensure_database(dbname: str = PG_DB) -> None:
    admin_conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname="postgres", user=PG_USER, password=PG_PASSWORD
    )
    try:
        admin_conn.autocommit = True
        with admin_conn.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_database WHERE datname = %s;", (dbname,))
            if cur.fetchone() is None:
                cur.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(dbname)))
    finally:
        admin_conn.close()


def get_connection(dbname: str = PG_DB):
    return psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=dbname, user=PG_USER, password=PG_PASSWORD
    )


def init_db(conn) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS public.processed_orders (
                order_id TEXT PRIMARY KEY,
                payload JSONB NOT NULL,
                processed_at TIMESTAMPTZ DEFAULT NOW()
            );
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS public.failed_events (
                id SERIAL PRIMARY KEY,
                raw_payload TEXT,
                error_message TEXT,
                failed_at TIMESTAMPTZ DEFAULT NOW()
            );
            """
        )
    conn.commit()


def validate_order_payload(data: dict) -> str:
    if not isinstance(data, dict):
        raise ValueError("Payload must be a JSON object")

    order_id = data.get("order_id")
    if not order_id or not str(order_id).strip():
        raise ValueError("Missing or empty order_id")

    if "amount" not in data or data["amount"] is None:
        raise ValueError("Missing amount")
    try:
        amount = float(data["amount"])
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Non-numeric amount: {data['amount']}") from exc
    if amount <= 0:
        raise ValueError(f"Invalid amount: {amount}")

    payment_status = str(data.get("payment_status", "")).upper()
    if payment_status and payment_status not in {"SUCCESS", "PAID", "COMPLETED"}:
        raise ValueError(f"Invalid payment_status: {payment_status}")

    return str(order_id).strip()


def handle_message(conn, raw_value: str) -> None:
    try:
        data = json.loads(raw_value)
        order_id = validate_order_payload(data)

        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO public.processed_orders (order_id, payload)
                VALUES (%s, %s::jsonb)
                ON CONFLICT (order_id) DO UPDATE
                SET payload = EXCLUDED.payload, processed_at = NOW();
                """,
                (order_id, json.dumps(data)),
            )
        conn.commit()
        print(f"[PROCESSED] order_id={order_id}")
    except Exception as exc:
        conn.rollback()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO public.failed_events (raw_payload, error_message)
                    VALUES (%s, %s);
                    """,
                    (raw_value, str(exc)),
                )
            conn.commit()
            print(f"[FAILED] {exc}")
        except Exception as dlq_exc:
            conn.rollback()
            print(f"[DLQ_ERROR] failed to record error: {dlq_exc} | original={exc}")


def main() -> None:
    ensure_database(PG_DB)
    conn = get_connection(PG_DB)
    init_db(conn)

    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=KAFKA_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda b: b.decode("utf-8", errors="replace"),
    )
    print(f"Listening on {KAFKA_TOPIC} ({KAFKA_BOOTSTRAP}) -> {PG_DB} ({PG_HOST}:{PG_PORT})")
    try:
        for msg in consumer:
            handle_message(conn, msg.value)
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()
