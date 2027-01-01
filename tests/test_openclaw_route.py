import json
import socket
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import Request, ProxyHandler, build_opener

from broker.http import openclaw_wait_seconds, serve
from broker.openclaw import normalize_request
from broker.profiles import OPENCLAW_PROFILES_BY_MODEL, PROFILES, STRATA_MODEL
from broker.service import Broker
from support import TEXT, TEXT_MODEL, chat


class FakeWol:
    def wake(self):
        pass


class FakeOllama:
    def __init__(self, result=None):
        self.requests = []
        self.result = result or {
            "model": TEXT_MODEL, "message": {"role": "assistant", "content": "answer",
                "tool_calls": [{"function": {"name": "read", "arguments": {"path": "a"}}}]},
            "done": True, "done_reason": "stop", "prompt_eval_count": 19, "eval_count": 7,
        }

    def ps(self):
        return {"models": [{"name": TEXT_MODEL}]}

    def is_ready(self, model):
        return any(profile.model == model for profile in PROFILES.values())

    def unload(self, model):
        pass

    def run(self, kind, request):
        self.requests.append((kind, request))
        return {**self.result, "model": request["model"]}


class OpenClawRouteTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.ollama = FakeOllama()
        self.broker = Broker(Path(self.tmp.name) / "jobs.sqlite3", self.ollama, FakeWol())
        self.server = serve(self.broker, port=0)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.url = f"http://127.0.0.1:{self.server.server_port}/openclaw/api/chat"
        self.opener = build_opener(ProxyHandler({}))

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)
        self.broker.db.close()
        self.tmp.cleanup()

    def request(self, body, headers=None):
        return Request(self.url, data=json.dumps(body).encode(),
                       headers={"Content-Type": "application/json", **(headers or {})}, method="POST")

    def sample(self, stream=False):
        return {"model": TEXT_MODEL, "stream": stream, "messages": [
            {"role": "system", "content": "Use tools"},
            {"role": "user", "content": "First"},
            {"role": "assistant", "content": "", "tool_calls": [
                {"function": {"name": "read", "arguments": {"path": "a"}}}]},
            {"role": "tool", "content": "file content", "tool_call_id": "call-1", "tool_name": "read"},
            {"role": "user", "content": "Continue"},
        ], "tools": [{"type": "function", "function": {
            "name": "read", "description": "Read file", "parameters": {"type": "object"}}}],
            "options": {"num_ctx": 131072, "num_predict": 16384, "temperature": 0.2},
            "think": "low", "truncate": False, "shift": False}

    def submit(self, payload, **fields):
        return self.broker.submit(TEXT, "chat", payload, source="openclaw", **fields)

    def wait_queued(self):
        deadline = time.monotonic() + 2
        while self.broker.health()["queue_depth"] == 0 and time.monotonic() < deadline:
            time.sleep(.005)
        self.assertEqual(self.broker.health()["queue_depth"], 1)

    def test_nonstream_full_history_tools_and_real_response(self):
        output = {}
        def client():
            with self.opener.open(self.request(self.sample()), timeout=5) as response:
                output["status"] = response.status
                output["body"] = json.loads(response.read())
                output["job"] = response.headers["X-Broker-Job-Id"]
        caller = threading.Thread(target=client)
        caller.start(); self.wait_queued()
        self.assertTrue(self.broker.dispatch_once(frozenset({"openclaw"})))
        caller.join(timeout=2)
        self.assertFalse(caller.is_alive())
        self.assertEqual(output["status"], 200)
        self.assertEqual(output["body"], self.ollama.result)
        self.assertEqual(self.broker.status(output["job"])["source"], "openclaw")
        kind, request = self.ollama.requests[0]
        self.assertEqual(kind, "chat")
        self.assertEqual(request["messages"], self.sample()["messages"])
        self.assertEqual(request["tools"], self.sample()["tools"])
        self.assertEqual(request["options"]["num_ctx"], 131072)
        self.assertEqual(request["options"]["num_predict"], 16384)
        self.assertEqual(request["think"], "low")
        self.assertFalse(request["stream"])

    def test_stream_heartbeats_then_native_terminal_tool_frame(self):
        output = {}
        def client():
            with self.opener.open(self.request(self.sample(stream=True)), timeout=5) as response:
                output["status"] = response.status
                output["frames"] = [json.loads(line) for line in response.read().splitlines()]
        with patch("broker.http.HEARTBEAT_SECONDS", .02):
            caller = threading.Thread(target=client)
            caller.start(); self.wait_queued(); time.sleep(.07)
            self.broker.dispatch_once(frozenset({"openclaw"}))
            caller.join(timeout=2)
        self.assertFalse(caller.is_alive())
        self.assertEqual(output["status"], 200)
        self.assertTrue(any(frame.get("done") is False for frame in output["frames"]))
        self.assertEqual(output["frames"][-1], self.ollama.result)

    def test_model_and_payload_bounds(self):
        for change in ({"model": "evil"}, {"messages": []},
                       {"tools": [{"type": "function", "function": {"name": "x"}}]},
                       {"truncate": True}, {"options": {"num_ctx": True}},
                       {"options": {"num_gpu": 99}},
                       {"options": {"temperature": float("nan")}}):
            body = {**self.sample(), **change}
            with self.assertRaises(HTTPError) as caught:
                self.opener.open(self.request(body))
            self.assertEqual(caught.exception.code, 400)
        capped = self.sample()
        capped["options"] = {"num_ctx": 999999, "num_predict": 999999}
        with self.assertRaisesRegex(ValueError, "999999.*262144.*qwen3.8"):
            self.submit(normalize_request(capped))
        with self.assertRaises(HTTPError) as caught:
            self.opener.open(self.request(capped))
        self.assertEqual(caught.exception.code, 400)

    def test_all_configured_models_route_to_server_owned_profiles(self):
        cases = {
            TEXT_MODEL: (262_144, 16_384, False),
            "qwen3-vl:2b-instruct-q4_K_M": (262_144, 2_048, True),
            "deepseek-ocr:latest": (8_192, 2_048, True),
            "glm-ocr:latest": (131_072, 8_192, True),
        }
        # Strata has its own executor and its own tests.
        self.assertEqual(set(OPENCLAW_PROFILES_BY_MODEL), {*cases, STRATA_MODEL})
        for model, (context, output, vision) in cases.items():
            with self.subTest(model=model):
                profile = OPENCLAW_PROFILES_BY_MODEL[model]
                self.assertEqual((PROFILES[profile].max_context, PROFILES[profile].max_output),
                                 (context, output))
                body = {**self.sample(), "model": model,
                        "options": {"num_ctx": context, "num_predict": output}}
                if vision:
                    body["messages"] = [{"role": "user", "content": "describe",
                                         "images": ["aGVsbG8="]}]
                result = {}
                def client():
                    with self.opener.open(self.request(body), timeout=5) as response:
                        result["body"] = json.loads(response.read())
                        result["id"] = response.headers["X-Broker-Job-Id"]
                caller = threading.Thread(target=client)
                caller.start(); self.wait_queued()
                self.assertTrue(self.broker.dispatch_once(frozenset({"openclaw"})))
                caller.join(timeout=2)
                self.assertFalse(caller.is_alive())
                self.assertEqual(result["body"]["model"], model)
                self.assertEqual(result["body"]["message"]["tool_calls"],
                                 self.ollama.result["message"]["tool_calls"])
                self.assertEqual(self.broker.status(result["id"])["profile"], profile)
                request = self.ollama.requests[-1][1]
                self.assertEqual(request["model"], model)
                self.assertEqual(request["options"]["num_ctx"], context)
                self.assertEqual(request["options"]["num_predict"], output)
                if vision:
                    self.assertEqual(request["messages"][0]["images"], ["aGVsbG8="])
                other = self.broker.submit(profile, "chat", normalize_request(body), source="other")
                self.assertEqual(other["source"], "other")
                self.broker.cancel(other["id"])
                with self.assertRaisesRegex(ValueError, "physical context limit unavailable"):
                    self.broker.submit(profile, "chat", {**normalize_request(body),
                                                          "model": "caller-chosen:bad"},
                                       source="openclaw")
                if not vision:
                    with self.assertRaises(HTTPError) as caught:
                        self.opener.open(self.request({**body, "messages": [
                            {"role": "user", "content": "x", "images": ["aGVsbG8="]}]}))
                    self.assertEqual(caught.exception.code, 400)
        for model in ("caller-chosen:bad", "", None):
            with self.subTest(model=model), self.assertRaises(HTTPError) as caught:
                self.opener.open(self.request({**self.sample(), "model": model}))
            self.assertEqual(caught.exception.code, 400)
            self.assertIn("configured OpenClaw model", caught.exception.read().decode())

    def test_options_think_and_images_are_bounded_and_passed_on(self):
        model, profile = "qwen3-vl:2b-instruct-q4_K_M", "openclaw-qwen3-vl-2b"

        def submit(body, kind="chat"):
            return self.broker.submit(profile, kind, {"model": model, **body}, source="openclaw")

        image = {"role": "user", "content": "describe", "images": ["aGVsbG8="] * 4}
        for options, expected in (({}, {"num_ctx": 262_144, "num_predict": 2048}),
                                  ({"num_ctx": 2048, "num_predict": 128},) * 2):
            for think in (None, False, True):
                body = {"messages": [image], "options": options}
                if think is not None:
                    body["think"] = think
                job = submit(body)
                self.assertTrue(self.broker.dispatch_once(frozenset({"openclaw"})))
                sent = self.ollama.requests[-1][1]
                self.assertEqual((sent["model"], sent["options"], sent["messages"]),
                                 (model, expected, [image]))
                self.assertEqual((sent["keep_alive"], sent["_broker_timeout_seconds"]), ("300s", 600))
                self.assertIs(sent["truncate"], False)
                self.assertIs(sent["shift"], False)
                self.assertIs(sent.get("think"), think)
                self.assertEqual(self.broker.status(job["id"])["state"], "completed")
        for body, error in (
            ({"messages": [{**image, "images": ["aGVsbG8="] * 5}]}, "too many images"),
            ({"messages": [image, {**image, "images": ["aGVsbG8="]}]}, "too many images"),
            ({"messages": [{**image, "role": "assistant"}]}, "images require"),
            ({"messages": [{**image, "images": ["not base64!"]}]}, "valid base64"),
            ({**chat(), "options": {"num_ctx": 262_145}}, "physical limit"),
            ({**chat(), "options": {"thinking_budget": 128}}, "unsupported Ollama options"),
            ({**chat(), "reasoning_budget": 128}, "unsupported Ollama chat"),
            ({**chat(), "shift": True}, "not allowed"),
            ({**chat(), "think": []}, "thinking level"),
        ):
            with self.subTest(body=body), self.assertRaisesRegex(ValueError, error):
                submit(body)
        with self.assertRaisesRegex(ValueError, "requires source openclaw"):
            submit({"messages": [image]}, kind="generate")

    def test_idempotency_queue_bound_and_failed_executor(self):
        payload = normalize_request(self.sample())
        first = self.submit(payload, external_id="turn-1")
        self.assertEqual(self.submit(payload, external_id="turn-1")["id"], first["id"])
        self.broker.dispatch_once(frozenset({"openclaw"}))
        self.assertEqual(self.submit(payload, external_id="turn-1")["id"], first["id"])
        different = normalize_request({**self.sample(), "messages": [{"role": "user", "content": "other"}]})
        with self.assertRaisesRegex(ValueError, "idempotency key"):
            self.submit(different, external_id="turn-1")
        # No job-count admission cap: a backlog far above the old limit of 8
        # accumulates instead of returning 429.
        for n in range(20):
            self.submit(payload, external_id=f"turn-{n+2}")
        # A further direct submit still has no count cap: total 22 queued.
        self.submit(payload, external_id="turn-22")
        self.assertEqual(self.broker.health()["queue_depth"], 21)
        self.assertGreater(self.broker.health()["queue_depth"], 8)  # above the old cap
        # And the generic /v1/jobs route also admits a 23rd backlog job: 202, not 429.
        generic = Request(
            f"http://127.0.0.1:{self.server.server_port}/v1/jobs",
            data=json.dumps({"profile": TEXT, "kind": "chat", "source": "openclaw",
                             "payload": payload, "external_id": "generic-backlog"}).encode(),
            headers={"Content-Type": "application/json"}, method="POST",
        )
        with self.opener.open(generic, timeout=5) as response:
            self.assertEqual(response.status, 202)
            self.assertEqual(json.loads(response.read())["state"], "queued")
        self.assertEqual(self.broker.health()["queue_depth"], 22)
        self.ollama.result = {"done": False, "message": {"role": "assistant", "content": "partial"}}
        self.broker.dispatch_once(frozenset({"openclaw"}))
        self.assertEqual(self.broker.status(self.broker.db.execute(
            "SELECT id FROM jobs WHERE external_id='turn-2'").fetchone()[0])["state"], "failed")

    def test_streaming_failure_has_native_error_and_keyed_timeout_can_reattach(self):
        output = {}
        def client():
            with self.opener.open(self.request(self.sample(stream=True)), timeout=5) as response:
                output["frames"] = [json.loads(line) for line in response.read().splitlines()]
        caller = threading.Thread(target=client)
        caller.start(); self.wait_queued()
        self.ollama.result = {"message": {"role": "assistant", "content": "partial"}, "done": False}
        self.broker.dispatch_once(frozenset({"openclaw"}))
        caller.join(timeout=2)
        self.assertFalse(caller.is_alive())
        self.assertEqual(output["frames"][-1]["status"], 502)
        self.assertEqual(output["frames"][-1]["error"], "broker job failed")

        with patch("broker.http.openclaw_wait_seconds", return_value=.05), patch("broker.http.HEARTBEAT_SECONDS", .02):
            with self.assertRaises(HTTPError) as caught:
                self.opener.open(self.request(self.sample(), {"Idempotency-Key": "retry-turn"}),
                                 timeout=2)
            self.assertEqual(caught.exception.code, 504)
        job = self.broker.db.execute("SELECT id,state FROM jobs WHERE external_id='retry-turn'").fetchone()
        self.assertEqual(job["state"], "queued")
        self.assertEqual(self.submit(normalize_request(self.sample()),
                                     external_id="retry-turn")["id"], job["id"])

    def test_rejects_numeric_thinking_and_fractional_integer_options(self):
        for change in (
            *({"think": value} for value in (0, 1, 0.0, 1.0)),
            *({"options": {field: 1.5}} for field in ("top_k", "repeat_last_n", "seed")),
        ):
            with self.subTest(change=change), self.assertRaises(HTTPError) as caught:
                self.opener.open(self.request({**self.sample(), **change}))
            self.assertEqual(caught.exception.code, 400)
        self.assertEqual(self.broker.health()["queue_depth"], 0)

    def test_expired_reattached_result_returns_410_in_both_modes(self):
        body = self.sample()
        payload = normalize_request(body)
        job = self.submit(payload, external_id="expired-turn")
        self.broker.dispatch_once(frozenset({"openclaw"}))
        with self.broker.db:
            self.broker.db.execute(
                "UPDATE jobs SET result_json=NULL,compaction_state='metadata_only' WHERE id=?",
                (job["id"],),
            )
        for streaming in (False, True):
            with self.subTest(streaming=streaming), self.assertRaises(HTTPError) as caught:
                self.opener.open(self.request(
                    {**body, "stream": streaming}, {"Idempotency-Key": "expired-turn"},
                ))
            self.assertEqual(caught.exception.code, 410)
            self.assertIn("expired", caught.exception.read().decode())

    def test_openclaw_retries_are_not_count_limited(self):
        payload = normalize_request(self.sample())
        cancelled = self.submit(payload)
        self.broker.cancel(cancelled["id"])
        failed = [self.submit(payload) for _ in range(2)]
        with self.broker.db:
            for job in failed:
                self.broker.db.execute(
                    "UPDATE jobs SET state='failed' WHERE id=?", (job["id"],),
                )
        # A queued backlog far above the old 8-job cap no longer blocks retry.
        active = [self.submit(payload) for _ in range(20)]
        self.assertEqual(self.broker.retry(cancelled["id"])["state"], "queued")
        result = self.broker.bulk_retry_failed("openclaw")
        self.assertEqual(result["retried"], 2)
        self.assertEqual(
            [self.broker.status(job["id"])["state"] for job in failed],
            ["queued", "queued"],
        )
        self.broker.cancel(active[-1]["id"])

    def test_poll_pending_openclaw_job_does_not_hydrate_payload(self):
        job = self.submit(normalize_request(self.sample()))
        with patch.object(self.broker, "status", side_effect=AssertionError("hydrated")):
            pending = self.broker.wait_for_terminal(
                job["id"], 0, hydrate_pending=False,
            )
        self.assertEqual(pending, {"id": job["id"], "state": "queued"})
        self.broker.dispatch_once(frozenset({"openclaw"}))
        terminal = self.broker.wait_for_terminal(job["id"], 0, hydrate_pending=False)
        self.assertEqual(terminal["result"]["done"], True)

    def test_duplicate_openclaw_keys_survive_restart(self):
        payload = normalize_request(self.sample())
        old = [self.submit(payload) for _ in range(2)]
        with self.broker.db:
            for job in old:
                self.broker.db.execute(
                    "UPDATE jobs SET external_id='legacy-duplicate' WHERE id=?",
                    (job["id"],),
                )
        reopened = Broker(self.broker.database, FakeOllama(), FakeWol())
        try:
            self.assertEqual(reopened.db.execute(
                "SELECT count(*) FROM jobs WHERE source='openclaw' "
                "AND external_id='legacy-duplicate'"
            ).fetchone()[0], 2)
        finally:
            reopened.db.close()

    def test_disconnect_cancels_unkeyed_and_timeout_returns_error(self):
        with patch("broker.http.HEARTBEAT_SECONDS", .02):
            sock = socket.create_connection(("127.0.0.1", self.server.server_port))
            body = json.dumps(self.sample()).encode()
            sock.sendall(b"POST /openclaw/api/chat HTTP/1.1\r\nHost: localhost\r\n"
                         + f"Content-Length: {len(body)}\r\nContent-Type: application/json\r\n\r\n".encode()
                         + body)
            self.wait_queued()
            sock.close()
            deadline = time.monotonic() + 2
            while self.broker.db.execute("SELECT state FROM jobs WHERE source='openclaw' ORDER BY created DESC LIMIT 1").fetchone()[0] != "cancelled" and time.monotonic() < deadline:
                time.sleep(.02)
            self.assertEqual(self.broker.db.execute(
                "SELECT state FROM jobs WHERE source='openclaw' ORDER BY created DESC LIMIT 1"
            ).fetchone()[0], "cancelled")
        with patch("broker.http.openclaw_wait_seconds", return_value=.05), patch("broker.http.HEARTBEAT_SECONDS", .02):
            with self.assertRaises(HTTPError) as caught:
                self.opener.open(self.request(self.sample()), timeout=2)
            self.assertEqual(caught.exception.code, 504)


class NativeWaitBudgetTests(unittest.TestCase):
    def test_waiter_outlives_execution(self):
        for name, seconds in ((TEXT, 1800), ("openclaw-strata-qwen4", 2100)):
            self.assertEqual(openclaw_wait_seconds(PROFILES[name]), seconds)


if __name__ == "__main__":
    unittest.main()
