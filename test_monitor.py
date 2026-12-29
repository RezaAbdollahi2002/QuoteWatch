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
