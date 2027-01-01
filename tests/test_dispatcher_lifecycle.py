"""Local lifecycle regressions: all inference/WOL is fake; no runtime DB."""
import contextlib
import hashlib
import io
import logging
import sys
import json
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from broker.http import serve
from broker.service import Broker, Dispatcher, SourcePolicy, LOGGER
from support import ANSWER, TEXT, chat


class DispatcherLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = str(Path(self.temp.name) / "queue.sqlite3")
        self.backend = Mock()
        self.backend.ps.return_value = {"models": []}
        self.backend.is_ready.return_value = True
        self.backend.run.return_value = dict(ANSWER)
        self.wol = Mock()
        self.now = 100.0
        self.broker = self.make_broker()
        # Storage methods are separately covered; lifecycle tests inject at
        # these exact seams without running retention/checkpoint housekeeping.
        self.broker.storage.maybe_checkpoint = Mock()
        self.broker.storage.maybe_maintain = Mock()

    def make_broker(self):
        broker = Broker(self.path, self.backend, self.wol, clock=lambda: self.now)
        self.addCleanup(broker.db.close)
        return broker

    def submit(self, prompt="private test input"):
        return self.broker.submit(TEXT, "chat", chat(prompt),
                                  source="alpha")

    def request(self, path, body=None):
        server = serve(self.broker, port=0)
        self.addCleanup(server.server_close)
        worker = threading.Thread(target=server.handle_request)
        worker.start()
        try:
            request = Request(
                f"http://127.0.0.1:{server.server_port}" + path,
                data=json.dumps(body).encode() if body is not None else None,
                headers={"Content-Type": "application/json"},
            )
            try:
                with urlopen(request, timeout=2) as response:
                    return response.status, json.loads(response.read())
            except HTTPError as error:
                return error.code, json.loads(error.read())
        finally:
            worker.join(3)
            self.assertFalse(worker.is_alive())

    def fail_dispatcher(self, dispatcher):
        with self.assertLogs("ollama_inference_broker.audit", level="ERROR") as logs:
            dispatcher.start()
            dispatcher.join(2)
        self.assertFalse(dispatcher.is_alive())
        self.assertTrue(dispatcher.stop_event.is_set())
        status = self.broker.health()
        self.assertEqual(status["status"], "degraded")
        self.assertEqual(status["dispatcher"]["state"], "failed")
        self.assertTrue(status["dispatcher"]["restart_required"])
        self.assertFalse(status["dispatcher"]["alive"])
        event = json.loads(logs.records[-1].getMessage())
        self.assertEqual(event["event"], "dispatcher.failed")
        self.assertTrue(event["frames"])
        self.assertNotIn("SENSITIVE", json.dumps(event))
        return status, event

    def test_all_lifecycle_seams_are_contained_once_without_automatic_retry(self):
        seams = ("policy", "recover", "checkpoint", "maintenance", "dispatch")
        for seam in seams:
            with self.subTest(seam=seam):
                # One dispatcher per Broker; new local DB connection per case.
                if self.broker._dispatcher is not None:
                    self.broker = self.make_broker()
                policy = Mock()
                policy.enabled_sources.return_value = frozenset({"alpha"})
                dispatcher = Dispatcher(self.broker, interval=0.001, policy=policy)
                # Rebind selected seam only; use a sentinel containing secret
                # text to prove it cannot enter health/log output.
                owner, name = {
                    "policy": (policy, "enabled_sources"),
                    "recover": (self.broker, "recover"),
                    "checkpoint": (self.broker.storage, "maybe_checkpoint"),
                    "maintenance": (self.broker.storage, "maybe_maintain"),
                    "dispatch": (self.broker, "dispatch_once"),
                }[seam]
                with patch.object(owner, name, side_effect=RuntimeError("SENSITIVE input")) as fault:
                    status, event = self.fail_dispatcher(dispatcher)
                    for _ in range(5):
                        self.broker.health()
                    fault.assert_called_once()
                self.assertEqual(event["phase"], seam)
                self.assertEqual(status["dispatcher"]["error_type"], "RuntimeError")
                self.assertNotIn("SENSITIVE", json.dumps(status))
                self.backend.run.assert_not_called()
                self.wol.wake.assert_not_called()

    def test_baseexception_and_audit_failure_are_contained(self):
        dispatcher = Dispatcher(self.broker)
        dispatcher.drain()
        with (
            patch.object(self.broker, "dispatch_once", return_value=False),
            patch.object(self.broker, "_audit", side_effect=SystemExit("SENSITIVE")),
        ):
            status, _ = self.fail_dispatcher(dispatcher)
        self.assertEqual(status["dispatcher"]["error_type"], "SystemExit")
        self.assertEqual(status["dispatcher"]["phase"], "dispatch")

    def test_completion_and_failure_commit_error_preserves_uncertain_attempt(self):
        target = self.submit("unknown outcome")
        self.now += 1  # Distinct FIFO timestamp; UUID tie-break must not select next_job.
        next_job = self.submit("next distinct input")
        before = self.broker.db.execute("SELECT payload FROM jobs WHERE id=?",
                                        (target["id"],)).fetchone()[0]
        dispatcher = Dispatcher(self.broker, interval=0.001,
                                allowed_sources=frozenset({"alpha"}))
        # A backend returned, but completion cannot be committed; the fallback
        # failure transaction fails too. This is the incident's custody hazard.
        with (
            patch.object(self.broker, "_finish_execution",
                         side_effect=RuntimeError("SENSITIVE completion")),
            patch.object(self.broker.storage, "record_terminal_retention",
                         side_effect=OSError("SENSITIVE DB failure")),
        ):
            self.fail_dispatcher(dispatcher)
        self.backend.run.assert_called_once()
        self.assertEqual(self.broker.status(target["id"])["state"], "running")
        attempt = self.broker.db.execute(
            "SELECT * FROM job_attempts WHERE job_id=?", (target["id"],)).fetchone()
        self.assertIsNone(attempt["finished"])
        self.assertIsNone(attempt["outcome"])
        self.assertEqual(self.broker.status(next_job["id"])["state"], "queued")
        self.assertEqual(self.broker.db.execute("SELECT payload FROM jobs WHERE id=?",
                                               (target["id"],)).fetchone()[0], before)
        with self.assertRaisesRegex(RuntimeError, "controlled broker restart"):
            Dispatcher(self.broker)
        # Model the operator's paused restart only after confirmed backend idle.
        self.broker.set_queue_paused(True)
        self.broker.db.close()
        self.now = 10000.0
        self.broker = self.make_broker()
        self.assertTrue(self.broker.queue_paused())
        recovered = self.broker.status(target["id"])
        self.assertEqual(recovered["state"], "failed")
        self.assertEqual([recovered[k] for k in
                          ("attempt_count", "retry_count", "requeue_count")], [1, 0, 0])
        self.assertIsNone(recovered.get("result"))
        attempt = self.broker.db.execute(
            "SELECT * FROM job_attempts WHERE job_id=?", (target["id"],)).fetchone()
        self.assertEqual(attempt["outcome"], "lease_expired")
        self.assertIsNotNone(attempt["finished"])
        self.assertEqual(self.broker.db.execute("SELECT payload FROM jobs WHERE id=?",
                                               (target["id"],)).fetchone()[0], before)
        self.broker.recover()  # idempotent; must never requeue uncertain input
        self.assertFalse(self.broker.dispatch_once())
        self.backend.run.assert_called_once()
        self.broker.set_queue_paused(False)
        self.assertTrue(self.broker.dispatch_once())
        self.assertEqual(self.broker.status(next_job["id"])["state"], "completed")
        self.assertEqual(self.broker.status(target["id"])["attempt_count"], 1)
        self.assertEqual(self.backend.run.call_count, 2)

    def test_health_http_failed_503_disabled_200_and_admissions_cannot_mask_death(self):
        code, health = self.request("/healthz")
        self.assertEqual(code, 200)
        self.assertEqual(health["dispatcher"]["state"], "disabled")
        dispatcher = Dispatcher(self.broker)
        with patch.object(self.broker, "recover", side_effect=OSError("SENSITIVE")):
            self.fail_dispatcher(dispatcher)
        self.submit("admission refreshes DB health cache")
        with (
            patch.object(self.broker, "lock", Mock()),
            patch.object(self.broker, "db", Mock()),
        ):
            code, health = self.request("/healthz")
        self.assertEqual(code, 503)
        self.assertEqual(health["status"], "degraded")
        self.assertEqual(health["queue_status"], "ready")
        self.assertEqual(health["queue_depth"], 1)
        self.backend.run.assert_not_called()
        self.backend.ps.assert_not_called()
        self.wol.wake.assert_not_called()

    def test_starting_stopped_and_unexpected_thread_exit_are_not_healthy(self):
        dispatcher = Dispatcher(self.broker)
        self.assertEqual(self.request("/healthz")[0], 503)
        dispatcher.stop_event.set()
        dispatcher.start()
        dispatcher.join(2)
        self.assertEqual(self.broker.health()["dispatcher"]["state"], "stopped")
        self.assertEqual(self.request("/healthz")[0], 503)
        # Supervision must not trust a stale "running" lifecycle assignment.
        dispatcher._lifecycle = {"state": "running", "phase": "dispatch",
                                  "restart_required": False}
        self.assertEqual(self.broker.health()["dispatcher"]["state"], "stopped")
        self.assertEqual(self.request("/healthz")[0], 503)

    def test_paused_and_drained_dispatcher_is_live_without_backend_inference(self):
        self.submit()
        self.broker.set_queue_paused(True)
        dispatcher = Dispatcher(self.broker, interval=0.001)
        dispatcher.drain()
        waiting = threading.Event()
        original_wait = dispatcher.stop_event.wait
        def wait(timeout):
            waiting.set()
            return original_wait(timeout)
        with patch.object(dispatcher.stop_event, "wait", side_effect=wait):
            dispatcher.start()
            try:
                self.assertTrue(waiting.wait(2))
                code, health = self.request("/healthz")
                self.assertEqual(code, 200)
                self.assertTrue(health["dispatcher"]["alive"])
                self.assertEqual(health["dispatcher"]["state"], "running")
                self.assertTrue(self.broker.queue_paused())
                self.backend.run.assert_not_called()
            finally:
                dispatcher.stop_event.set()
                dispatcher.join(2)
        self.assertFalse(dispatcher.is_alive())

    def test_policy_dispatch_and_admission_controls_are_not_bypassed(self):
        policy_path = Path(self.temp.name) / "policy.json"
        def save(enabled, admission=True):
            policy_path.write_text(json.dumps({"version": 1, "sources": {
                "alpha": {"enabled": enabled, "admission_allowed": admission, "weight": 1},
            }}))
        save(False)
        policy = SourcePolicy(policy_path)
        self.broker.use_source_policy(policy)
        self.submit()
        dispatcher = Dispatcher(self.broker, interval=0.001, policy=policy)
        reached = threading.Event()
        original_wait = dispatcher.stop_event.wait
        def wait(timeout):
            reached.set()
            return original_wait(timeout)
        with patch.object(dispatcher.stop_event, "wait", side_effect=wait):
            dispatcher.start()
            try:
                self.assertTrue(reached.wait(2))
                self.backend.run.assert_not_called()
                self.wol.wake.assert_not_called()
            finally:
                dispatcher.stop_event.set()
                dispatcher.join(2)
        save(False, False)
        # Native API control has not been replaced by a lifecycle-side gate.
        from broker.service import SourceAdmissionBlocked
        with self.assertRaises(SourceAdmissionBlocked):
            self.submit("blocked admission")

    def test_existing_cancel_api_preserves_unattempted_payload_identity_and_custody(self):
        target = self.submit("same input")
        duplicate = self.submit("same input")
        def custody(job_id):
            return dict(self.broker.db.execute(
                "SELECT id,source,profile,kind,payload,input_hash,external_id,"
                "source_item_id,attempt_count,retry_count,requeue_count "
                "FROM jobs WHERE id=?", (job_id,)).fetchone())
        before = custody(duplicate["id"])
        digest = hashlib.sha256(before["payload"].encode()).hexdigest()
        self.broker.set_queue_paused(True)
        # Do not change the uncertain original while cancelling its duplicate.
        with self.broker.db:
            self.broker.db.execute(
                "UPDATE jobs SET state='running',started=90,lease_until=200,"
                "attempt_count=1 WHERE id=?", (target["id"],))
        code, result = self.request("/v1/jobs/" + duplicate["id"] + "/cancel", {})
        self.assertEqual(code, 200)
        self.assertEqual(result["state"], "cancelled")
        self.assertEqual(custody(duplicate["id"]), before)
        self.assertEqual(hashlib.sha256(custody(duplicate["id"])["payload"].encode())
                         .hexdigest(), digest)
        self.assertEqual(self.broker.db.execute(
            "SELECT count(*) FROM job_attempts WHERE job_id=?",
            (duplicate["id"],)).fetchone()[0], 0)
        events = list(self.broker.db.execute(
            "SELECT event_type,from_state,to_state FROM audit_events WHERE job_id=?",
            (duplicate["id"],)))
        self.assertIn(("job.cancelled", "queued", "cancelled"), [tuple(x) for x in events])
        self.assertNotIn("job.running", [x[0] for x in events])
        self.assertNotIn("scheduler.selected", [x[0] for x in events])
        self.assertEqual(self.broker.status(target["id"])["state"], "running")
        self.assertFalse(self.broker.dispatch_once())
        self.backend.run.assert_not_called()


class DispatcherDiagnosticBoundaryTests(unittest.TestCase):
    """No Broker construction, DB, network, backend or service operations."""

    def exercise_sink(self, handler):
        sentinel = "PRIVATE_DISPATCH_EXCEPTION_MUST_NEVER_REACH_STDERR"
        dispatcher = Dispatcher(SimpleNamespace(_dispatcher=None))
        def fail_loop():
            raise RuntimeError(sentinel)
        dispatcher._run_loop = fail_loop
        stderr = io.StringIO()
        with (
            patch.object(LOGGER, "handlers", [handler]),
            patch.object(LOGGER, "propagate", False),
            patch.object(LOGGER, "disabled", False),
            patch.object(LOGGER, "level", logging.ERROR),
            patch.object(logging, "raiseExceptions", True),
            patch.object(threading, "excepthook") as excepthook,
            contextlib.redirect_stderr(stderr),
        ):
            dispatcher.start()
            dispatcher.join(2)
            self.assertFalse(dispatcher.is_alive())
            excepthook.assert_not_called()
            self.assertTrue(logging.raiseExceptions)  # No global suppression.
        status = dispatcher.snapshot()
        self.assertEqual(status["state"], "failed")
        self.assertEqual(status["error_type"], "RuntimeError")
        self.assertTrue(status["restart_required"])
        self.assertTrue(dispatcher.stop_event.is_set())
        self.assertNotIn(sentinel, stderr.getvalue())
        self.assertNotIn(sentinel, json.dumps(status))
        self.assertNotIn("Exception in thread", stderr.getvalue())
        return stderr.getvalue()

    def test_raising_handler_cannot_leak_private_exception_through_excepthook(self):
        contexts, records = [], []
        class BrokenHandler(logging.Handler):
            def emit(self, record):
                contexts.append(sys.exception())
                records.append(record.getMessage())
                raise OSError("synthetic sink unavailable")
        self.assertEqual(self.exercise_sink(BrokenHandler()), "")
        self.assertEqual(contexts, [None])
        self.assertEqual(json.loads(records[0])["event"], "dispatcher.failed")
        self.assertNotIn("PRIVATE_DISPATCH", records[0])

    def test_stdlib_stream_handleError_has_no_private_exception_context(self):
        class BrokenStream:
            def write(self, _):
                raise OSError("synthetic stream unavailable")
            def flush(self):
                pass
        stderr = self.exercise_sink(logging.StreamHandler(BrokenStream()))
        # Stdlib can still diagnose its own stream failure. It must not chain
        # the original dispatch exception, even with raiseExceptions=True.
        self.assertIn("--- Logging error ---", stderr)
        self.assertIn("synthetic stream unavailable", stderr)
        self.assertNotIn("RuntimeError:", stderr)

    def test_diagnostic_preparation_failure_is_contained_before_emission(self):
        with (
            patch("broker.service.traceback.walk_tb",
                  side_effect=OSError("PRIVATE_FORMATTING_FAILURE")),
            self.assertLogs(LOGGER, level="ERROR") as captured,
        ):
            stderr = self.exercise_sink(LOGGER.handlers[0])
        self.assertEqual(stderr, "")
        record = json.loads(captured.records[-1].getMessage())
        self.assertEqual(record, {"event": "dispatcher.failed", "diagnostic": "unavailable"})


if __name__ == "__main__":
    unittest.main()
