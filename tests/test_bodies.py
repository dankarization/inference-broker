import json
import os
import tempfile
import threading
import time
import unittest
from pathlib import Path

from broker.bodies import INLINE_LIMIT, MARK, BodyUnavailable
from broker.service import Broker
from test_broker import FakeOllama, FakeWol

BIG = "x" * (INLINE_LIMIT + 1)


class BodyFileTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.database = Path(temporary.name) / "broker.sqlite3"
        self.calls = []
        self.broker = Broker(self.database, FakeOllama(self.calls), FakeWol(self.calls))
        self.addCleanup(self.broker.db.close)
        self.directory = Path(f"{self.database}.bodies")

    def files(self):
        return sorted(self.directory.glob("*")) if self.directory.exists() else []

    def submit(self, prompt=BIG, **extra):
        return self.broker.submit("interactive", "generate", {"prompt": prompt}, **extra)

    def stored(self, job_id):
        return self.broker.db.execute("SELECT payload FROM jobs WHERE id=?", (job_id,)).fetchone()[0]

    def test_small_body_stays_in_the_database(self):
        job = self.submit("short")
        self.assertEqual(json.loads(self.stored(job["id"]))["prompt"], "short")
        self.assertEqual(self.files(), [])

    def test_large_body_is_a_private_file_and_reads_back_unchanged(self):
        job = self.submit()
        self.assertLess(len(self.stored(job["id"])), 300)
        self.assertEqual(len(self.files()), 1)
        self.assertEqual(self.broker.status(job["id"])["payload"]["prompt"], BIG)
        if os.name == "posix":
            self.assertEqual(self.files()[0].stat().st_mode & 0o077, 0)
            self.assertEqual(self.directory.stat().st_mode & 0o077, 0)

    def test_scheduler_still_sees_the_model(self):
        job = self.broker.submit("openclaw", "chat", {
            "model": "gemma4:12b", "messages": [{"role": "user", "content": BIG}]}, source="openclaw")
        self.assertEqual(self.broker.db.execute(
            "SELECT json_extract(payload,'$.model') FROM jobs WHERE id=?", (job["id"],)
        ).fetchone()[0], "gemma4:12b")

    def test_execution_gets_the_full_body_and_then_drops_the_file(self):
        job = self.submit()
        self.assertTrue(self.broker.dispatch_once())
        self.assertEqual(self.broker.status(job["id"])["state"], "completed")
        self.assertIn(BIG, json.dumps(self.calls, default=str))
        self.assertEqual(self.files(), [])

    def test_missing_or_damaged_file_fails_the_job_instead_of_running_it(self):
        for damage in (lambda path: path.unlink(), lambda path: path.write_bytes(b"broken")):
            job = self.submit()
            damage(self.broker.bodies._path(job["id"]))
            self.assertEqual(self.broker.status(job["id"])["payload"], {})
            self.assertTrue(self.broker.dispatch_once())
            self.assertEqual(self.broker.status(job["id"])["state"], "failed")
        with self.assertRaises(BodyUnavailable):
            self.broker.bodies.load("0" * 36, json.dumps({MARK: "0" * 64}))

    def test_clients_cannot_forge_a_stub(self):
        with self.assertRaises(ValueError):
            self.broker.submit("interactive", "generate", {MARK: "0" * 64, "prompt": "x"})

    def test_resubmission_with_the_same_id_keeps_one_file(self):
        request = {"model": "gemma4:12b", "messages": [{"role": "user", "content": BIG}]}
        ids = {self.broker.submit("openclaw-gemma4", "chat", request, source="openclaw",
                                  external_id="same")["id"] for _ in range(2)}
        self.assertEqual(len(ids), 1)
        self.assertEqual(len(self.files()), 1)

    def test_sweep_removes_only_old_unreferenced_files(self):
        kept = self.submit()
        expired = self.submit()
        self.broker.db.execute("UPDATE jobs SET payload='{}' WHERE id=?", (expired["id"],))
        self.broker.db.commit()
        orphan = self.directory / ("0" * 8 + "-0000-0000-0000-" + "0" * 12 + ".json.z")
        orphan.write_bytes(b"x")
        foreign = self.directory / "notes.txt"
        foreign.write_bytes(b"x")
        old = time.time() - 7200
        for path in self.files():
            os.utime(path, (old, old))
        fresh = self.directory / "fresh.tmp"
        fresh.write_bytes(b"x")
        self.assertEqual(self.broker.bodies.sweep(self.broker.db, threading.RLock()), 2)
        self.assertEqual(self.files(), sorted([self.broker.bodies._path(kept["id"]), foreign, fresh]))


if __name__ == "__main__":
    unittest.main()
