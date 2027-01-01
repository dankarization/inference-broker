import json
import tempfile
import threading
import unittest
from urllib.request import Request, urlopen

from broker.compat import CompatibilityError, stream_frames, submit, validate_shutterstock_video_payload
from broker.http import serve
from broker.service import Broker
from support import OCR, TEXT, TEXT_MODEL, chat


class NoExternalWol:
    def wake(self): raise AssertionError("compatibility admission must not send WOL")


class NoExternalOllama:
    def ps(self): raise AssertionError("compatibility admission must not query Ollama")


class CompatibilityTests(unittest.TestCase):
    def make(self):
        self.tmp = tempfile.NamedTemporaryFile()
        return Broker(self.tmp.name, NoExternalOllama(), NoExternalWol(), clock=iter(range(1000)).__next__)

    def test_chat_is_admitted_without_model_escalation_or_external_calls(self):
        broker = self.make()
        job = submit(broker, "chat", {"profile": TEXT, "model": TEXT_MODEL, **chat("test"), "keep_alive": "forever", "options": {"num_ctx": 4096, "num_predict": 4096}})
        self.assertEqual(job["state"], "queued")
        self.assertEqual(job["payload"]["options"], {"num_ctx": 4096, "num_predict": 4096})
        self.assertNotIn("model", job["payload"]); self.assertNotIn("keep_alive", job["payload"])

    def test_correlation_metadata_is_not_copied_into_inference_payload(self):
        broker = self.make()
        job = submit(broker, "chat", {
            "profile": OCR, **chat("test"),
            "source_item_id": "photo-42", "external_id": "batch-7",
        })
        self.assertEqual(job["source_item_id"], "photo-42")
        self.assertEqual(job["external_id"], "batch-7")
        self.assertNotIn("source_item_id", job["payload"])
        self.assertNotIn("external_id", job["payload"])

    def test_request_validation_rejects_unknown_profile_and_model_override(self):
        broker = self.make()
        with self.assertRaisesRegex(CompatibilityError, "server-side profile"): submit(broker, "generate", {"prompt": "x"})
        with self.assertRaisesRegex(CompatibilityError, "server-side profile"): submit(broker, "generate", {"profile": "shutterstock", "prompt": "photo"})
        with self.assertRaisesRegex(CompatibilityError, "caller model"): submit(broker, "generate", {"profile": OCR, "model": "evil", "prompt": "x"})
        with self.assertRaisesRegex(CompatibilityError, "messages"): submit(broker, "chat", {"profile": TEXT, "messages": []})

    def test_shutterstock_video_accepts_frames_but_rejects_unbounded_input(self):
        request = {"prompt": "classify", "images": ["aGVsbG8="], "format": {"type": "object"}}
        self.assertEqual(validate_shutterstock_video_payload(
            {**request, "options": {"num_ctx": 999999}}), request)
        with self.assertRaisesRegex(CompatibilityError, "base64"):
            validate_shutterstock_video_payload({**request, "images": ["not base64!"]})
        with self.assertRaisesRegex(CompatibilityError, "JSON Schema"):
            validate_shutterstock_video_payload({**request, "format": "json"})

    def test_admission_uses_global_fifo_order(self):
        broker = self.make()
        low = submit(broker, "chat", {"profile": OCR, **chat("low")})
        high = submit(broker, "chat", {"profile": TEXT, **chat("high")})
        self.assertEqual(low["queue_position"], 1)
        self.assertEqual(broker.status(low["id"])["queue_position"], 1)
        self.assertEqual(high["queue_position"], 2)

    def test_compatibility_ignores_removed_legacy_scheduling_field(self):
        job = submit(self.make(), "chat", {
            "profile": TEXT, **chat("x"), "priority": 1,
        })
        self.assertNotIn("priority", job["payload"])

    def test_ndjson_frames_cover_queued_cancellation_and_failure(self):
        broker = self.make()
        queued = submit(broker, "chat", {"profile": OCR, **chat("queued")})
        admission = [json.loads(frame) for frame in stream_frames(queued)]
        self.assertEqual(admission[0]["broker"]["state"], "queued"); self.assertFalse(admission[0]["done"])
        cancellation = [json.loads(frame) for frame in stream_frames(broker.cancel(queued["id"]))]
        self.assertEqual(cancellation[-1]["done_reason"], "cancelled")
        failed = submit(broker, "chat", {"profile": OCR, **chat("failed")})
        with broker.db: broker.db.execute("UPDATE jobs SET state='failed', error='synthetic' WHERE id=?", (failed["id"],))
        failure = [json.loads(frame) for frame in stream_frames(broker.status(failed["id"]))]
        self.assertTrue(failure[-1]["done"]); self.assertEqual(failure[-1]["error"], "broker job failed")

    def test_http_chat_streams_only_admission_without_dispatch(self):
        broker = self.make(); server = serve(broker, port=0)
        thread = threading.Thread(target=server.handle_request); thread.start()
        try:
            request = Request(
                f"http://127.0.0.1:{server.server_port}/api/chat",
                data=json.dumps({"profile": OCR, **chat("local"), "stream": True}).encode(),
                headers={"Content-Type": "application/json"}, method="POST",
            )
            with urlopen(request) as response:
                self.assertEqual(response.status, 202)
                self.assertEqual(response.headers["Content-Type"], "application/x-ndjson")
                frame = json.loads(response.read().splitlines()[0])
            self.assertEqual(frame["broker"]["state"], "queued")
            self.assertFalse(frame["done"])
        finally:
            thread.join(timeout=1); server.server_close()
