import sqlite3
import unittest
from monitor import check, ingest, setup, stats


class QualityTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        setup(self.db)

    def test_units(self):
        q = dict(id="A", source="Partner", year=2024, weight_lb=3200, restraint="manual")
        self.assertEqual(check(q), [])
        q["weight_lb"] *= 1000
        self.assertEqual(check(q), ["Invalid weight_lb"])

    def test_replay(self):
        for pos in ("0:1", "0:1", "2:3"):
            ingest(self.db, b'{"id":"same","source":"Agency"}', pos, 40)
        self.assertEqual(stats(self.db, 40)["feeds"]["Agency"], [1, 1])

    def test_malformed(self):
        for pos in ("0:1", "0:1", "1:1"):
            ingest(self.db, b'bad', pos, 21)
        self.assertEqual(stats(self.db, 21)["feeds"]["Unknown"], [2, 2])

    def test_window(self):
        ingest(self.db, b'{}', "1:2", 20)
        self.assertEqual(stats(self.db, 79)["buckets"][0], [1, 1])
        self.assertFalse(stats(self.db, 80)["recent"])


class IntelligenceTests(unittest.TestCase):
    def window(self, weight, n=50):
        import json
        from intelligence import analyze
        rows = []
        for i in range(n):
            q = dict(id=str(i), source="Partner", weight_lb=weight,
                     year=2022, restraint="manual")
            rows.append(("Partner", ", ".join(check(q)), json.dumps(q)))
        return analyze(rows, ["Partner"])

    def test_valid_shift(self):
        feed = self.window(9200)["Partner"]
        self.assertEqual(feed["errors"], 0)
        self.assertEqual(feed["anomalies"], 50)
        self.assertTrue(feed["shifted"])

    def test_small_sample(self):
        self.assertIsNone(self.window(9400, 39)["Partner"]["drift"])

    def test_unit_failure(self):
        from intelligence import investigate
        feeds = self.window(4200000)
        self.assertEqual(feeds["Partner"]["anomalies"], 0)
        self.assertIn("units", investigate(feeds))

    def test_baseline(self):
        import json
        import random
        from intelligence import analyze
        rng = random.Random(89)
        rows = [("Direct", "", json.dumps(dict(weight_lb=int(rng.triangular(2200, 6400, 3900)),
                 year=rng.randint(1998, 2027)))) for _ in range(500)]
        self.assertFalse(analyze(rows, ["Direct"])["Direct"]["shifted"])

    def test_model_and_fallback(self):
        from io import BytesIO
        from unittest.mock import patch
        from intelligence import report
        def respond(req, timeout):
            self.assertNotIn(b"example", req.data)
            return BytesIO(b'{"response":"Review the feed."}')
        with patch.dict("os.environ", OLLAMA_URL="http://localhost:11434"):
            feeds = self.window(9000)
            self.assertEqual(report(feeds, respond)["model"], "Review the feed.")
            failed = report(feeds, lambda *a, **kw: BytesIO(b"invalid"))
            self.assertIn("unavailable", failed["warning"])
            self.assertIn("vehicle mix", failed["summary"])
