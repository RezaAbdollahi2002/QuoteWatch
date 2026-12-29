"""Local synthetic quote stream and data-quality console."""
from intelligence import analyze, report, baseline
import json
import os
import random
import sqlite3
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

BROKER = os.getenv("BROKER", "localhost:9092")
DB = os.getenv("DB", "quotes.db")
TOPIC = "synthetic.quotes.v1"
sources = ("Direct", "Agency", "Partner")
mode = "normal"


def generate():
    source = random.choice(sources)
    weight = int(random.triangular(2200, 6400, 3900))
    if source == "Partner" and mode == "error":
        weight *= 1000  # Simulate an accidental change of units.
    elif source == "Partner" and mode == "shift":
        weight = random.randint(8100, 9900)
    return dict(id=uuid.uuid4().hex, source=source, weight_lb=weight,
                restraint=None if random.random() < .025 else random.choice(["manual", "automatic"]),
                year=random.randint(1998, 2027))


def check(q):
    if not isinstance(q, dict) or not isinstance(q.get("id"), str) or not q["id"]:
        return ["Invalid identity"]
    errors = []
    if q.get("source") not in sources:
        errors.append("Unknown source")
    for field, low, high in [("weight_lb", 1000, 12000), ("year", 1980, 2027)]:
        value = q.get(field)
        if type(value) is not int or not low <= value <= high:
            errors.append("Invalid " + field)
    if q.get("restraint") not in ("manual", "automatic"):
        errors.append("Missing or invalid restraint")
    return errors


def setup(db):
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("""CREATE TABLE IF NOT EXISTS events(
        id TEXT PRIMARY KEY, ts INTEGER, source TEXT, issue TEXT, payload TEXT)""")
    db.execute("CREATE INDEX IF NOT EXISTS by_time ON events(ts)")


def ingest(db, raw, position, now):
    try:
        q = json.loads(raw)
        errors = check(q)
    except (ValueError, RecursionError):
        q, errors = {}, ["Malformed JSON"]
    valid_id = isinstance(q, dict) and isinstance(q.get("id"), str) and q["id"]
    key = "id:" + q["id"] if valid_id else "offset:" + position
    source = q.get("source") if isinstance(q, dict) else None
    with db:
        db.execute("INSERT OR IGNORE INTO events VALUES(?,?,?,?,?)",
                   (key, now, source if source in sources else "Unknown",
                    ", ".join(errors), raw.decode(errors="replace")))


def stats(db, now):
    start = now - 59
    rows = db.execute("""SELECT ts,source,issue,payload FROM events
                         WHERE ts BETWEEN ? AND ?""", (start, now)).fetchall()
    buckets = [[0, 0] for _ in range(60)]
    feeds = {s: [0, 0] for s in sources}
    for ts, source, issue, raw in rows:
        for counts in (buckets[ts-start], feeds.setdefault(source, [0, 0])):
            counts[0] += 1
            counts[1] += bool(issue)
    recent = db.execute("""SELECT source,issue,payload FROM events
        WHERE ts BETWEEN ? AND ? AND issue!='' ORDER BY ts DESC,rowid DESC LIMIT 8""",
                        (start, now)).fetchall()
    return dict(buckets=buckets, feeds=feeds, recent=recent, mode=mode,
                analysis=analyze([r[1:] for r in rows], sources))


def publish():
    from confluent_kafka import Producer
    producer = Producer({"bootstrap.servers": BROKER, "enable.idempotence": True})
    def delivered(err, msg):
        if err:
            print("Delivery failure", err)
    while True:
        q = generate()
        producer.produce(TOPIC, key=q["id"], value=json.dumps(q), callback=delivered)
        producer.poll(0)
        time.sleep(.05)


def consume():
    from confluent_kafka import Consumer
    client = Consumer({"bootstrap.servers": BROKER, "group.id": "quotewatch-v1",
                       "auto.offset.reset": "earliest", "enable.auto.commit": False})
    client.subscribe([TOPIC])
    db = sqlite3.connect(DB)
    try:
        while True:
            msg = client.poll(1)
            if msg is None:
                continue
            if msg.error():
                print(msg.error())
                continue
            ingest(db, msg.value() or b"", f"{msg.partition()}:{msg.offset()}", int(time.time()))
            client.commit(message=msg, asynchronous=False)
    finally:
        client.close()
        db.close()


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/":
            data = Path("index.html").read_bytes()
            mime = "text/html"
        elif self.path == "/stats":
            db = sqlite3.connect(DB)
            try:
                data = json.dumps(stats(db, int(time.time()))).encode()
            finally:
                db.close()
            mime = "application/json"
        else:
            return self.send_error(404)
        self.send_response(200)
        self.send_header("Content-Type", mime + "; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        global mode
        if self.path not in ("/break", "/restore", "/shift", "/report") or self.headers.get("X-Demo") != "1":
            return self.send_error(400)
        if self.path == "/report":
            db = sqlite3.connect(DB)
            try:
                result = report(stats(db, int(time.time()))["analysis"])
            finally:
                db.close()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(result).encode())
            return
        mode = {"/break":"error", "/shift":"shift", "/restore":"normal"}[self.path]
        self.send_response(204)
        self.end_headers()

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    from confluent_kafka.admin import AdminClient, NewTopic
    from confluent_kafka import KafkaException, KafkaError
    admin = AdminClient({"bootstrap.servers": BROKER})
    while True:
        try:
            admin.create_topics([NewTopic(TOPIC, 3, 1)], request_timeout=5)[TOPIC].result()
            break
        except KafkaException as exc:
            if exc.args[0].code() == KafkaError.TOPIC_ALREADY_EXISTS:
                break
            print("Waiting for Kafka", exc)
            time.sleep(2)
    baseline()
    database = sqlite3.connect(DB)
    setup(database)
    database.close()
    server = ThreadingHTTPServer((os.getenv("BIND", "127.0.0.1"), 8080), Handler)
    for task in (publish, server.serve_forever):
        threading.Thread(target=task, daemon=True).start()
    consume()
