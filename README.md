# Real-Time E-Commerce Event Streaming Pipeline

Event-driven data engineering project built with **FastAPI**, **Apache Kafka**, and **PostgreSQL** (run locally via **Docker Compose**). It ingests order events, validates payloads, handles duplicate orders idempotently, and routes invalid events to a Dead-Letter Queue (DLQ).

## Architecture

```mermaid
flowchart LR
    A[FastAPI / Producer<br/>app.py / main.py] --> B[Apache Kafka<br/>ecommerce-events]
    B --> C[Sink Consumer<br/>postgres_sink.py]
    C -->|Valid Orders| D[(PostgreSQL: e-commerce DB<br/>public.processed_orders)]
    C -->|Invalid / BAD-EVENT| E[(PostgreSQL: e-commerce DB<br/>public.failed_events)]
