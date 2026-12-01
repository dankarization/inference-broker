"""Scoped regression tests; isolated in-memory DB and in-process HTTP handler only."""
import base64
import io
import json
import unittest
from unittest.mock import Mock, patch

from broker.compat import NEXTCLOUD_SOURCES, validate_nextcloud_payload
from broker.http import serve
from broker.policy import normalize_source_policy
from broker.service import Broker

SOURCES = ("nextcloud", "nextcloud-alt10")
PROFILE = "nextcloud-eval-qwen"
FAMILY_ERROR = "Nextcloud requires its dedicated source/profile and generate"


def payload():
    return {"prompt": "Describe this image.", "images": [base64.b64encode(b"image").decode()], "think": True}


def post(broker, source, projection="nextcloud-final-v1"):
    # Capture the real nested Handler without binding a socket or starting a server.
    with patch("broker.http.ThreadingHTTPServer") as server:
        serve(broker, policy=getattr(broker, "source_policy", None))
    handler_class = server.call_args.args[1]
    handler = object.__new__(handler_class)
    handler.path = "/v1/jobs?projection=" + projection
    body = json.dumps(dict(profile=PROFILE, kind="generate", source=source,
                           payload=payload(), external_id="test-http", source_item_id="1")).encode()
    handler.headers = {"Content-Length": str(len(body))}
    handler.rfile = io.BytesIO(body)
    handler._json = Mock()
    handler.do_POST()
    return handler._json.call_args.args


def get_projection(broker, job_id):
    with patch("broker.http.ThreadingHTTPServer") as server:
        serve(broker, policy=getattr(broker, "source_policy", None))
    handler = object.__new__(server.call_args.args[1])
    handler.path = "/v1/jobs/" + job_id + "?projection=nextcloud-final-v1"
    handler._json = Mock()
    handler.do_GET()
    return handler._json.call_args.args


class AdmissionTests(unittest.TestCase):
    def setUp(self):
        policy = Mock()
        policy.snapshot.return_value = {"sources": normalize_source_policy(
            {"sources": {s: {"enabled": True, "weight": 1} for s in SOURCES}})}
        policy.admission_allowed.return_value = True
        policy.storage_config.side_effect = lambda source: policy.snapshot.return_value["sources"][source]
        self.ollama = Mock()
        self.wol = Mock()
        self.broker = Broker(":memory:", self.ollama, self.wol,
                             source_policy=policy, min_free_space_bytes=1)
        self.addCleanup(self.broker.db.close)

    def submit(self, source, profile=PROFILE, kind="generate", **kwargs):
        return self.broker.submit(profile, kind, payload(), source=source,
                                  external_id="test-admission", source_item_id="1", **kwargs)

    def test_source_family_exact(self):
        self.assertIsInstance(NEXTCLOUD_SOURCES, frozenset)
        self.assertEqual(NEXTCLOUD_SOURCES, frozenset(SOURCES))

    def test_both_sources_admit_existing_eval_profile_without_execution(self):
        for source in SOURCES:
            with self.subTest(source=source):
                job = self.submit(source)
                self.assertEqual((job["source"], job["profile"], job["kind"], job["state"]),
                                 (source, PROFILE, "generate", "queued"))
                stored = self.broker.db.execute("SELECT payload FROM jobs WHERE id=?", (job["id"],)).fetchone()[0]
                self.assertEqual(json.loads(stored), validate_nextcloud_payload(payload(), PROFILE))
        self.assertEqual(self.broker.db.execute("SELECT count(*) FROM jobs").fetchone()[0], 2)
        self.assertEqual(self.ollama.mock_calls, [])
        self.assertEqual(self.wol.mock_calls, [])

    def test_both_sources_reject_mismatched_profile(self):
        for source in SOURCES:
            with self.subTest(source=source), self.assertRaisesRegex(ValueError, "^" + FAMILY_ERROR + "$"):
                self.submit(source, profile="interactive")

    def test_nextcloud_profile_rejects_unrelated_source(self):
        for source in ("other", None):
            with self.subTest(source=source), self.assertRaisesRegex(ValueError, "^" + FAMILY_ERROR + "$"):
                self.submit(source)

    def test_both_sources_reject_chat(self):
        for source in SOURCES:
            with self.subTest(source=source), self.assertRaisesRegex(ValueError, "^" + FAMILY_ERROR + "$"):
                self.submit(source, kind="chat")

    def test_both_sources_reject_transcribe(self):
        for source in SOURCES:
            with self.subTest(source=source), self.assertRaises(ValueError):
                self.submit(source, kind="transcribe")

    def test_both_sources_still_require_correlation_ids(self):
        for source in SOURCES:
            for missing in ("external_id", "source_item_id"):
                ids = dict(external_id="test", source_item_id="1")
                ids[missing] = None
                with self.subTest(source=source, missing=missing), self.assertRaisesRegex(
                    ValueError, "^Nextcloud requires external_id and source_item_id$"
                ):
                    self.broker.submit(PROFILE, "generate", payload(), source=source, **ids)

    def test_nextcloud_existing_idempotency_and_projection(self):
        first = self.submit("nextcloud")
        again = self.submit("nextcloud")
        self.assertEqual(first, again)
        projected = self.broker.nextcloud_projection(first)
        self.assertEqual(projected["projection"], "nextcloud-final-v1")
        self.assertNotIn("payload", projected)

    def test_http_nextcloud_real_projection_unchanged(self):
        status, response = post(self.broker, "nextcloud")
        self.assertEqual(status, 202)
        self.assertEqual(response["source"], "nextcloud")
        self.assertEqual(response["projection"], "nextcloud-final-v1")

    def test_alt10_projection_helper_accepts_dedicated_job(self):
        job = self.submit("nextcloud-alt10")
        projected = self.broker.nextcloud_projection(job)
        self.assertEqual(projected["source"], "nextcloud-alt10")
        self.assertEqual(projected["projection"], "nextcloud-final-v1")
        self.assertNotIn("payload", projected)

    def test_alt10_real_http_projection_returns_202(self):
        status, response = post(self.broker, "nextcloud-alt10")
        self.assertEqual(status, 202)
        self.assertEqual(response["source"], "nextcloud-alt10")
        self.assertEqual(response["projection"], "nextcloud-final-v1")
        self.assertNotIn("payload", response)
        self.assertEqual(self.broker.db.execute("SELECT count(*) FROM jobs").fetchone()[0], 1)

    def test_both_sources_real_get_projection_returns_200(self):
        for source in SOURCES:
            with self.subTest(source=source):
                job = self.submit(source)
                status, response = get_projection(self.broker, job["id"])
                self.assertEqual(status, 200)
                self.assertEqual(response, self.broker.nextcloud_projection(job))

    def test_unrelated_source_get_projection_rejected_with_original_error(self):
        for source in ("other", None, ""):
            with self.subTest(source=source), patch.object(
                self.broker, "status", return_value={"source": source, "profile": PROFILE}
            ), patch.object(self.broker, "producer_storage_job", return_value=False):
                self.assertEqual(get_projection(self.broker, "unrelated-job"),
                                 (400, {"error": "projection requires a dedicated Nextcloud job"}))


class HTTPProjectionGateTests(unittest.TestCase):
    def setUp(self):
        self.broker = Mock()
        self.broker.source_policy = None
        self.broker.submit.return_value = {"id": "isolated"}
        self.broker.nextcloud_projection.return_value = {"projection": "nextcloud-final-v1"}

    def test_both_sources_pass_post_projection_gate(self):
        for source in SOURCES:
            with self.subTest(source=source):
                self.broker.reset_mock()
                status, response = post(self.broker, source)
                self.assertEqual(status, 202)
                self.assertEqual(response["projection"], "nextcloud-final-v1")
                self.broker.submit.assert_called_once()
                self.assertEqual(self.broker.submit.call_args.args[3], source)
                self.broker.nextcloud_projection.assert_called_once_with({"id": "isolated"})

    def test_other_sources_rejected_before_submit(self):
        for source in ("other", None, ""):
            with self.subTest(source=source):
                self.broker.reset_mock()
                self.assertEqual(post(self.broker, source), (400, {"error": "unsupported projection"}))
                self.broker.submit.assert_not_called()

    def test_other_projection_names_rejected_before_submit(self):
        for source in SOURCES:
            for projection in ("other", "", "nextcloud-final-v2", "nextcloud-final-v1&projection=other"):
                with self.subTest(source=source, projection=projection):
                    self.broker.reset_mock()
                    self.assertEqual(post(self.broker, source, projection), (400, {"error": "unsupported projection"}))
                    self.broker.submit.assert_not_called()


if __name__ == "__main__":
    unittest.main()
