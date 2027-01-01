import base64
import io
import json
import os
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from broker import lanes, voice, voice_gpu
from broker.service import Broker, Dispatcher, content_evidence

GIGAAM, WHISPER = lanes.GIGAAM, lanes.WHISPER
SETTINGS = {f"BROKER_{name}_{part}": value
            for name in ("GIGAAM", "WHISPER_GPU", "WHISPER_LARGE", "DIARIZATION", "LAPTOP_GIGAAM", "LAPTOP_WHISPER")
            for part, value in (("URL", "http://127.0.0.1:1"), ("TOKEN", "test"))}


def wait_for(check, seconds=5):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if check():
            return True
        time.sleep(0.01)
    return False


class LaneTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        environment = patch.dict(os.environ, SETTINGS)
        environment.start()
        self.addCleanup(environment.stop)
        ollama = Mock()
        ollama.ps.return_value = {"models": []}
        self.broker = Broker(Path(self.tmp.name) / "q.db", ollama, Mock())
        self.addCleanup(self.broker.db.close)
        self.broker.enable_lanes()
        self.broker.lanes.ready = lambda lane: not self.broker.lanes.down.get(lane)

    def submit(self, profile=WHISPER, size=16, name="audio.ogg"):
        payload = {"audio_base64": base64.b64encode(b"a" * size).decode(), "filename": name}
        return self.broker.submit(profile, "transcribe", payload, source="local-voice")["id"]

    def takes(self, lane):
        with self.broker.lock:
            row = self.broker._next_voice(lane, None, None)
        return row and row["id"]

    def run_lane(self, lane, **answer):
        """Claim on `lane` and stay running until the returned event is set."""
        entered, release = threading.Event(), threading.Event()

        def work(row):
            entered.set()
            release.wait(10)
            self.broker._finish_execution(row, {"text": "ok"}, "test")
        with patch.object(self.broker, "_execute", work):
            thread = threading.Thread(target=self.broker.dispatch_once, kwargs={"lane": lane})
            thread.start()
            self.assertTrue(entered.wait(5))

        def finish():
            release.set()
            thread.join(5)
        self.addCleanup(finish)
        return finish

    def test_short_audio_goes_to_the_laptop_and_long_audio_to_the_gpu(self):
        short = self.submit()
        self.assertEqual((self.takes("laptop-whisper"), self.takes("gpu-whisper")), (short, None))
        self.broker.cancel(short)
        long = self.submit(size=1_000_000)
        self.assertEqual((self.takes("laptop-whisper"), self.takes("gpu-whisper")), (None, long))

    def test_second_worker_helps_when_the_first_is_busy_or_down(self):
        self.submit()
        finish = self.run_lane("laptop-whisper")
        second = self.submit()
        self.assertEqual(self.takes("gpu-whisper"), second)
        finish()
        self.assertIsNone(self.takes("gpu-whisper"))
        self.broker.lanes.down["laptop-whisper"] = True
        self.assertEqual(self.takes("gpu-whisper"), second)

    def test_meeting_parts_use_the_laptop_only_when_allowed(self):
        part = self.submit(name="recording-v2.wav")
        self.assertEqual((self.takes("laptop-whisper"), self.takes("gpu-whisper")), (None, part))
        self.broker.lanes.laptop_recordings = True
        self.assertEqual(self.takes("laptop-whisper"), part)

    def test_lanes_run_together_but_each_one_job_at_a_time(self):
        self.submit(), self.submit(), self.submit(GIGAAM)
        self.run_lane("laptop-whisper")
        self.assertFalse(self.broker.dispatch_once(lane="laptop-whisper"))
        self.run_lane("laptop-gigaam")
        self.run_lane("gpu-whisper")
        states = self.broker.db.execute("SELECT count(*) FROM jobs WHERE state='running'").fetchone()[0]
        self.assertEqual(states, 3)
        # The language model lane neither waits for voice jobs nor takes them.
        text = self.broker.submit("openclaw-strata-qwen4", "chat", {
            "messages": [{"role": "user", "content": "hi"}]}, source="openclaw")["id"]
        self.run_lane("llm")
        self.assertEqual(self.broker.status(text)["state"], "running")

    def test_llm_lane_ignores_voice_jobs(self):
        self.submit()
        self.assertFalse(self.broker.dispatch_once(lane="llm"))

    def test_disabled_source_is_respected(self):
        self.submit()
        with self.broker.lock:
            self.assertIsNone(self.broker._next_voice("laptop-whisper", frozenset({"openclaw"}), None))

    def test_dispatcher_runs_laptop_job_end_to_end(self):
        job = self.submit()
        requests = []

        def answer(profile, request, timeout):
            requests.append(request)
            return io.BytesIO(json.dumps({"text": "привет", "model": "whisper-medium-q8-laptop-vulkan"}).encode())
        with patch.object(voice, "open_worker", side_effect=answer):
            dispatcher = Dispatcher(self.broker, interval=0.01)
            dispatcher.start()
            try:
                self.assertTrue(wait_for(lambda: self.broker.status(job)["state"] in ("completed", "failed")))
            finally:
                dispatcher.stop_event.set()
                dispatcher.join(5)
                for lane in dispatcher.voice_lanes:
                    lane.join(5)
        self.assertEqual(self.broker.status(job)["result"]["text"], "привет")
        self.assertEqual(len(requests), 1)
        self.assertEqual(self.broker.executor_fences(), [])

    def test_wrong_laptop_model_fails_the_job(self):
        job = self.submit()
        with patch.object(voice, "open_worker", return_value=io.BytesIO(b'{"text":"x","model":"other"}')):
            self.assertTrue(self.broker.dispatch_once(lane="laptop-whisper"))
        self.assertEqual(self.broker.status(job)["state"], "failed")


class WarmModelTests(unittest.TestCase):
    """The same model is not loaded again for the next job."""

    def setUp(self):
        LaneTests.setUp(self)
        self.state = {p: dict(model=voice._HTTP_WORKERS[p][2], active_jobs=0, model_loaded=False,
                              request_tracking=True, request_owned_release=True, gpu_release_confirmed=True,
                              last_request_id=None) for p in voice_gpu.MEMORY_MIB}
        self.released = []

        def worker(profile, path, *, request_id=None, release=False):
            state = self.state[profile]
            if release:
                self.assertEqual(request_id, state["last_request_id"])
                self.released.append(profile)
                state.update(model_loaded=False, gpu_release_confirmed=True)
                return {"gpu_released": True}
            return dict(state)
        patcher = patch.object(voice_gpu, "worker", side_effect=worker)
        patcher.start()
        self.addCleanup(patcher.stop)

    def transcribe(self, profile):
        previous = self.state[profile]["last_request_id"] if self.state[profile]["model_loaded"] else None
        with voice_gpu.Guard(self.broker, "job-" + profile).claim(profile, 5) as claim:
            self.assertEqual(claim.previous_id, previous)
            self.assertIsNotNone(self.broker.executor_fence(profile))
            claim.upload_started = True
            self.state[profile].update(
                model_loaded=True, gpu_release_confirmed=False, last_request_id=claim.request_id)
        self.assertEqual(self.broker.executor_fences(), [])

    def test_next_job_reuses_the_loaded_model(self):
        self.transcribe(WHISPER)
        self.transcribe(WHISPER)
        self.transcribe(GIGAAM)
        self.assertEqual(self.released, [])

    def test_idle_models_leave_when_the_next_one_does_not_fit(self):
        self.transcribe(WHISPER)
        self.transcribe("voice-whisper-gpu-large-v3-v1")
        self.assertEqual(self.released, [WHISPER])

    def test_unfinished_request_keeps_the_fence(self):
        with patch.object(voice_gpu.time, "sleep"):
            with voice_gpu.Guard(self.broker, "job").claim(WHISPER, 5) as claim:
                claim.upload_started = True
                self.state[WHISPER].update(active_jobs=1, last_request_id=claim.request_id)
        self.assertFalse(self.broker.reconcile_executor_fence((WHISPER,)))
        self.assertTrue(self.broker.reconcile_executor_fence((GIGAAM,)))
        self.state[WHISPER]["active_jobs"] = 0
        self.assertTrue(self.broker.reconcile_executor_fence())

    def test_release_idle_frees_every_model(self):
        self.transcribe(WHISPER)
        self.transcribe(GIGAAM)
        voice_gpu.release_idle(self.broker)
        self.assertEqual(sorted(self.released), sorted([WHISPER, GIGAAM]))


class GpuMemoryTests(unittest.TestCase):
    def test_jobs_share_memory_and_whole_card_waits_in_order(self):
        memory = lanes.GpuMemory(3700)
        order = []
        deadline = time.monotonic() + 5

        def whole():
            with memory.reserve("ollama", 3700, deadline):
                order.append("ollama")

        def small():
            with memory.reserve("b", 900, deadline):
                order.append("b")
        with memory.reserve("a", 1500, deadline):
            with memory.reserve("c", 900, deadline):
                threads = [threading.Thread(target=whole)]
                threads[0].start()
                self.assertTrue(wait_for(lambda: len(memory._queue) == 1))
                threads.append(threading.Thread(target=small))
                threads[1].start()
                self.assertTrue(wait_for(lambda: len(memory._queue) == 2))
                self.assertEqual(order, [])
        for thread in threads:
            thread.join(5)
        self.assertEqual(order, ["ollama", "b"])
        self.assertEqual(memory.used, {})

    def test_waiting_ends_at_the_deadline(self):
        memory = lanes.GpuMemory(1000)
        with memory.reserve("a", 1000, time.monotonic() + 1):
            with self.assertRaises(TimeoutError):
                with memory.reserve("b", 1, time.monotonic() + 0.05):
                    self.fail("must not run")
        self.assertEqual(memory._queue, [])


if __name__ == "__main__":
    unittest.main()
