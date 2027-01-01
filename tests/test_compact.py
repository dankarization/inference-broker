import json
import tempfile
import time
import unittest
from pathlib import Path

from broker.bodies import INLINE_LIMIT
from broker.compact import compact
from broker.service import Broker
from test_broker import FakeOllama, FakeWol

BIG = "x" * (INLINE_LIMIT + 1)
DAY = 86_400


class CompactTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.old, self.new = (Path(temporary.name) / name for name in ("old.sqlite3", "new.sqlite3"))
        broker = Broker(self.old, FakeOllama([]), FakeWol([]))
        self.addCleanup(broker.db.close)
        self.broker = broker
        self.now = time.time()

    def job(self, state, age_days=0.0, prompt=BIG, **columns):
        job_id = self.broker.submit("interactive", "generate", {"prompt": "x"})["id"]
        finished = None if state == "queued" else self.now - age_days * DAY
        values = {"state": state, "finished": finished, "payload": json.dumps({"prompt": prompt}),
                  "result_json": '{"response":"text"}' if state == "completed" else None,
                  "body_retention_until": None, "metadata_retention_until": None, **columns}
        self.broker.db.execute(f"UPDATE jobs SET {','.join(f'{k}=?' for k in values)} WHERE id=?",
                               (*values.values(), job_id))
        self.broker.db.commit()
        return job_id

    def open(self):
        broker = Broker(self.new, FakeOllama([]), FakeWol([]))
        self.addCleanup(broker.db.close)
        return broker

    def test_rotation_is_applied_and_everything_else_survives(self):
        queued, small = self.job("queued"), self.job("queued", prompt="small")
        fresh_failed, old_failed = self.job("failed", 1), self.job("failed", 8)
        fresh_done, old_done = self.job("completed", 1), self.job("completed", 8)
        unconfirmed = self.job("completed", 30, result_storage_mode="producer_owned")
        source = self.old.read_bytes()
        report = compact(self.old, self.new, now=self.now)
        self.assertEqual(self.old.read_bytes(), source)
        self.assertEqual((report["cleared"], report["kept"], report["files"]), (2, 5, 2))

        new = self.open()
        self.assertEqual(new.status(queued)["payload"], {"prompt": BIG})
        self.assertEqual(new.status(small)["payload"], {"prompt": "small"})
        self.assertEqual(new.status(fresh_failed)["payload"], {"prompt": BIG})
        self.assertEqual(new.status(fresh_done)["result"], {"response": "text"})
        self.assertEqual(new.status(unconfirmed)["result"], {"response": "text"})
        for job_id in (old_failed, old_done):
            self.assertEqual(new.status(job_id)["payload"], {})
            self.assertNotIn("result", new.status(job_id))
            self.assertEqual(new.compact_status(job_id)["compaction_state"], "metadata_only")
        until = new.db.execute("SELECT body_retention_until,metadata_retention_until FROM jobs WHERE id=?",
                               (fresh_failed,)).fetchone()
        self.assertAlmostEqual(until[0], self.now + 6 * DAY, delta=1)
        self.assertAlmostEqual(until[1], self.now + 89 * DAY, delta=1)
        self.assertEqual(new.db.execute("PRAGMA auto_vacuum").fetchone()[0], 2)
        events = "SELECT count(*) FROM audit_events WHERE event_type='admission.accepted'"
        self.assertEqual(new.db.execute(events).fetchone()[0], 7)
        self.assertEqual(new.db.execute("SELECT job_count FROM storage_source_usage").fetchone()[0], 7)
        self.assertTrue(new.dispatch_once())
        self.assertEqual(new.status(queued)["state"], "completed")

    def test_refuses_a_running_job_or_an_existing_target(self):
        self.job("running")
        with self.assertRaisesRegex(ValueError, "still running"):
            compact(self.old, self.new)
        with self.assertRaisesRegex(ValueError, "already exists"):
            compact(self.old, self.new)


if __name__ == "__main__":
    unittest.main()
