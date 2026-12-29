# QuoteWatch

Watch a simulated auto insurance feed fail and recover in real time. QuoteWatch uses Apache Kafka to separate the generation of synthetic quotes from their validation. No customer or employer data is included.

## Run locally

Install Docker Desktop with Compose. From this folder run

    docker compose up --build

Allow time for the broker to initialize, then open http://localhost:8080. Temporary connection retries are expected during startup.

1. Wait 15 seconds. Occasional missing restraint codes create a small baseline of flagged quotes.
2. Click **Simulate unit error**. The Partner feed now sends values 1,000 times too large in the weight field. Compare its flagged fraction against Direct and Agency. Expand a row to inspect the original payload.
3. Click **Restore partner feed**. New Partner quotes return to normal. Earlier failures remain visible until they leave the 60-second window. Close expanded rows to resume refreshing the issue list.

Stop with Ctrl+C and run `docker compose down`. The SQLite volume persists. For a fresh demo, `docker compose down -v` permanently removes this project's stored demo data.

## Engineering decisions

- Python generates roughly 20 events per second. An idempotent producer sends JSON keyed by quote ID to synthetic.quotes.v1 with three partitions. Kafka orders events within a partition.
- A single consumer group reads the topic. The consumer writes to SQLite before committing each Kafka offset. A crash between writes can cause redelivery. The first record for each ID wins, so a replay does not inflate counts. Records without usable IDs use partition and offset as a fallback within the lifetime of the topic.
- The dashboard polls GET /stats every second. Metrics count unique records by processing time, including flagged ones. A quote with several failures counts once. Thresholds are illustrative rules for this synthetic fleet, not industry standards.
- This is a local demo. The broker is single-node and ephemeral. The SQLite table grows over time. Do not expose the unauthenticated dashboard publicly. For longer deployments, add retention, authentication, durable replicated brokers and monitoring of consumer lag.

## Test

Run `python -m unittest -v` with Python 3.12. Unit tests use in-memory SQLite and do not need Kafka.

To run without Docker, start a local Kafka broker at localhost:9092 with permission to create topics, then run

    python -m pip install confluent-kafka==2.16.2
    python monitor.py

Open http://localhost:8080. The Python client uses plaintext for local development.
