# QuoteWatch

Watch a simulated auto insurance feed fail and recover in real time. QuoteWatch uses Apache Kafka to separate the generation of synthetic quotes from their validation. No customer or employer data is included.

## What the dashboard measures

- **Rules** flag missing fields and implausible values. A 9,200 lb vehicle passes the weight rule.
- **Isolation Forest** scores the weight and model year of rule-passing quotes. A seeded baseline contains 3,000 synthetic vehicles, with a triangular weight distribution from 2,200 to 6,400 lb and a mode of 3,900 lb. The 1% contamination setting sets a training cutoff, not a measured fraud rate.
- **Drift** compares each feed’s last minute of positive integer weights (up to one billion pounds) with the baseline using the two-sample Kolmogorov–Smirnov distance. A feed needs at least 40 weights. A distance of 0.30 triggers an alert. This illustrative threshold measures the size of a shift.
- **Investigation** ranks feeds by drift and error or outlier fraction, checks for oversized values, and suggests a verification step. Select **Investigate window** to capture a report. A local language model can add a hypothesis. No remediation is performed.

## Run locally

Install Docker Desktop with Compose. From this folder run

    docker compose up --build

Allow time for the broker to initialize, then open http://localhost:8080. Temporary connection retries are expected during startup.

1. Wait 15 seconds. Occasional missing restraint codes create a small baseline of flagged quotes.
2. Click **Simulate unit error**. The Partner feed now sends values 1,000 times too large in the weight field. Compare its flagged fraction against Direct and Agency. Expand a row to inspect the original payload.
3. Click **Normal feed**. New Partner quotes return to normal. Earlier failures remain visible until they leave the 60-second window. Close expanded rows to resume refreshing the issue list.

Stop with Ctrl+C and run `docker compose down`. The SQLite volume persists. For a fresh demo, `docker compose down -v` permanently removes this project's stored demo data.

4. Try **Shift vehicle mix** for a minute. Partner weights move to 8,100–9,900 lb. Inspect the ML outliers and the drift distance. Select **Investigate window** again to refresh the report.

## Optional AI investigator

Local diagnostics work offline. To add AI commentary with Ollama, pull a model with `ollama pull llama3.2`. Set OLLAMA_URL to a trusted Ollama base URL reachable from the monitor process and optionally set OLLAMA_MODEL. For example, on Docker Desktop with a reachable host service use `http://host.docker.internal:11434`. Restart the monitor after changing settings. Only summary statistics are sent. Treat model text as a hypothesis. On timeout or invalid responses the dashboard retains its local report.

## Engineering decisions

- Python generates roughly 20 events per second. An idempotent producer sends JSON keyed by quote ID to synthetic.quotes.v1 with three partitions. Kafka orders events within a partition.
- A single consumer group reads the topic. The consumer writes to SQLite before committing each Kafka offset. A crash between writes can cause redelivery. The first record for each ID wins, so a replay does not inflate counts. Records without usable IDs use partition and offset as a fallback within the lifetime of the topic.
- The dashboard polls GET /stats every second. Metrics count unique records by processing time, including flagged ones. A quote with several failures counts once. Thresholds are illustrative rules for this synthetic fleet, not industry standards.
- This is a local demo. The broker is single-node and ephemeral. The SQLite table grows over time. Do not expose the unauthenticated dashboard publicly. For longer deployments, add retention, authentication, durable replicated brokers and monitoring of consumer lag.

## Test

With Python 3.12, install `python -m pip install -r requirements.txt` then run `python -m unittest -v`. Unit tests use in-memory SQLite and do not need Kafka.

To run without Docker, start a local Kafka broker at localhost:9092 with permission to create topics, then run

    python -m pip install -r requirements.txt
    python monitor.py

Open http://localhost:8080. The Python client uses plaintext for local development.

## Continuous integration and delivery

GitHub Actions runs the unit suite and starts a disposable Docker Compose stack. The smoke test exercises both fault modes through the HTTP API, checks reports and restores normal generation. Successful main builds deliver a downloadable source archive in Actions. No public backend is deployed. Run `python smoke.py` only against a dedicated local instance because it switches the synthetic feed mode.
