\# Real-Time E-Commerce Pipeline



An end-to-end streaming data pipeline that generates e-commerce order events, publishes them through Apache Kafka, processes them in Python, and sinks structured records into PostgreSQL.



\## Architecture



`order\_generator.py` / `orders.json` → \*\*Apache Kafka\*\* → `main.py` → `postgres\_sink.py` → \*\*PostgreSQL\*\* (`ecommerce\_db`)



\## Project Structure



\- `order\_generator.py` — Generates or streams sample e-commerce order payloads

\- `orders.json` — Sample order event structure

\- `main.py` — Coordinates streaming consumption and processing flow

\- `postgres\_sink.py` — Writes processed order records into PostgreSQL

\- `.gitignore` — Excludes local environment files, caches, and sensitive credentials



\## Setup \& Configuration



1\. Install required Python packages (for example, `kafka-python` and `psycopg2-binary` depending on your environment).

2\. Start Apache Kafka and PostgreSQL (`ecommerce\_db`).

3\. Configure database and broker settings via environment variables (do not commit `.env` or raw passwords).



\## Running the Pipeline



1\. Start the producer / order generator.

2\. Run `main.py` and `postgres\_sink.py` to consume events and persist them in PostgreSQL.



\## Verification



\- Verify row counts and recent orders in `ecommerce\_db` using SQL queries.

\- Optionally attach sanitized screenshots (terminal logs or query output) in `docs/` without exposing credentials.



