"""Old jobs whose profile or source is gone stay readable and never stop the queue."""
import json
import tempfile
import threading
import unittest
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener

from broker.http import serve
from broker.profiles import PROFILES, STRATA_MODEL
from broker.service import Broker, SourcePolicy
from support import ANSWER, TEXT, chat
from test_broker import FakeOllama, FakeWol

NOW = 1_000_000
# profile, source, kind, state
JOBS = (
    ("interactive", "interactive", "generate", "completed"),
    ("stt-whisper", "openclaw-voice", "transcribe", "completed"),
    ("nextcloud-eval-qwen", "nextcloud", "generate", "completed"),
    ("olya-vision-gemma", "olya-vision", "generate", "completed"),
    ("telegram-nightly-qwen38-v1", "telegram-nightly-eval-v1", "chat", "failed"),
    ("openclaw-gpt-oss", "openclaw", "chat", "cancelled"),
    ("batch-video", "never-in-the-code", "generate", "running"),
    ("openclaw", "openclaw", "chat", "queued"),
)


class RemovedProfileTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.now = NOW
        self.calls = []
        self.broker = self.open()
        with self.broker.db:
            for profile, source, kind, state in JOBS:
                finished = NOW - 50 if state in ("completed", "failed", "cancelled") else None
                self.broker.db.execute(
                    "INSERT INTO jobs(id,profile,kind,source,payload,result_json,state,created,queued_at,"
                    "started,finished,lease_until,external_id,source_item_id) "
                    "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (profile, profile, kind, source, json.dumps(chat("old")),
                     json.dumps(ANSWER) if state == "completed" else None, state, NOW - 100, NOW - 100,
                     None if state == "queued" else NOW - 90, finished,
                     NOW + 100 if state == "running" else None, profile, "item"))
        self.broker.db.close()
        self.broker = self.open()

    def open(self):
        broker = Broker(self.root / "jobs.sqlite3", FakeOllama(self.calls), FakeWol(self.calls),
                        clock=lambda: self.now)
        self.addCleanup(broker.db.close)
        return broker

    def http(self):
        server = serve(self.broker, port=0)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        opener = build_opener(ProxyHandler({}))

        def request(path, body=None):
            call = Request(f"http://127.0.0.1:{server.server_port}{path}",
                           data=None if body is None else json.dumps(body).encode(),
                           headers={"Content-Type": "application/json"})
            try:
                with opener.open(call, timeout=5) as response:
                    return response.status, response.read().decode()
            except HTTPError as error:
                return error.code, error.read().decode()
        return request

    def test_every_reader_accepts_old_jobs(self):
        for profile, *_ in JOBS:
            self.assertNotIn(profile, PROFILES)
        request = self.http()
        for path in ("/healthz", "/v1/metrics", "/v1/analytics", "/v1/forecast", "/v1/history?limit=30",
                     "/v1/dashboard", "/dashboard", "/v1/audit-events", "/v1/storage/health", "/v1/sources"):
            with self.subTest(path=path):
                self.assertEqual(request(path)[0], 200)
        history = {row["id"]: row for row in json.loads(request("/v1/history?limit=30")[1])["items"]}
        for profile, source, _, state in JOBS:
            with self.subTest(profile=profile):
                status, body = request(f"/v1/jobs/{profile}")
                self.assertEqual((status, json.loads(body)["state"]), (200, state))
                self.assertEqual(self.broker.compact_status(profile)["state"], state)
                self.assertEqual(request(f"/v1/jobs/{profile}/attempts")[0], 200)
                found = json.loads(request(f"/v1/correlations?source={source}&external_id={profile}")[1])
                self.assertEqual(found["jobs"][0]["job_id"], profile)
                if state in ("completed", "failed", "cancelled"):
                    self.assertEqual(history[profile]["profile"], profile)
        projected = request("/v1/jobs/nextcloud-eval-qwen?projection=nextcloud-final-v1")
        self.assertEqual(projected[0], 200)

    def test_new_work_for_removed_names_is_a_client_error(self):
        request = self.http()
        for profile, source, *_ in JOBS:
            status, body = request("/v1/jobs", {"profile": profile, "kind": "chat", "payload": chat(),
                                                "source": source})
            self.assertEqual((status, json.loads(body)["error"]), (400, "unknown profile"))
        for model in ("gpt-oss:20b", "qwen3.8:ad-iq2-xs", None):
            status, body = request("/openclaw/api/chat", {"model": model, **chat()})
            self.assertEqual(status, 400)
            self.assertIn("configured OpenClaw model", body)
        image = {"prompt": "x", "images": ["aGVsbG8="], "format": {"type": "object"}}
        self.assertEqual(request("/v1/olya-vision/generate", {**image, "model": "gemma4:12b"})[0], 400)
        # A repeated item still gets the answer stored under the old model.
        status, body = request("/v1/olya-vision/generate", {
            **image, "model": STRATA_MODEL, "external_id": "olya-vision-gemma", "source_item_id": "item"})
        self.assertEqual((status, json.loads(body)["broker"]["job_id"]), (200, "olya-vision-gemma"))
        self.assertEqual(request("/v1/jobs/telegram-nightly-qwen38-v1/retry", {})[0], 409)

    def test_queue_fails_old_work_and_goes_on(self):
        self.now += 200  # The running job has lost its lease by now.
        self.broker.recover()
        self.assertEqual(self.broker.status("batch-video")["state"], "failed")
        new = self.broker.submit(TEXT, "chat", chat())
        self.assertEqual(self.broker.forecast()["next_selections"][0]["job_id"], "openclaw")
        self.assertTrue(self.broker.dispatch_once())
        old = self.broker.status("openclaw")
        self.assertEqual(old["state"], "failed")
        self.assertIn("no longer exists", old["error"])
        self.assertTrue(self.broker.dispatch_once())
        self.assertEqual(self.broker.status(new["id"])["state"], "completed")
        self.assertEqual(self.broker.bulk_retry_failed("openclaw")["retried"], 0)

    def test_retention_cleans_old_jobs(self):
        path = self.root / "policy.json"
        path.write_text(json.dumps({"sources": {
            source: {"retention_enabled": True, "unacked_terminal_retention_seconds": 1,
                     "failed_cancelled_retention_seconds": 1}
            for _, source, *_ in JOBS}}))
        self.broker.use_source_policy(SourcePolicy(path))
        with self.broker.db:
            for profile, source, _, state in JOBS:
                if state in ("failed", "cancelled"):
                    self.broker.storage.record_terminal_retention(profile, source, state, NOW)
        self.now += 3600
        self.broker.storage.maybe_maintain(force=True)
        self.assertEqual(self.broker.status("openclaw-gpt-oss")["payload"], {})
        self.assertEqual(self.broker.dashboard()["observation"]["state"], "live")


if __name__ == "__main__":
    unittest.main()
