"""IsolatedEngine contract, exercised with a real child process and no GPU."""
from pathlib import Path
import sys
import tempfile
import textwrap
import time
import types
import unittest

WORKER = Path(__file__).resolve().parents[1] / "whisper"
sys.path.insert(0, str(WORKER))
from gigaam_engine import CandidateRejected  # noqa: E402
from isolated_engine import IsolatedEngine  # noqa: E402

TEMPLATE = types.SimpleNamespace(model_id="fake", supports_recording_v2=True,
                                 supports_language_override=True, supported_languages=frozenset({"ru"}))
CHILD = textwrap.dedent("""
    import os, subprocess, sys, time
    sys.path.insert(0, sys.argv[1])
    from gigaam_engine import CandidateRejected
    from isolated_engine import serve_child
    class Engine:
        def transcribe(self, source, work_dir, **options):
            name = source.name
            print("library noise on stdout")
            if name == "reject": raise CandidateRejected("empty_transcript")
            if name == "boom": raise ValueError("C:/secret/path")
            if name == "die": os._exit(3)
            if name == "tool":
                # Like ffmpeg: inherits our stdin and looks at it.
                subprocess.run([sys.executable, "-c", "import sys; sys.stdin.read()"], timeout=10, check=True)
            if name == "hang": time.sleep(60)
            return {"text": "привет", "pid": os.getpid(), "language": options["language"]}
    serve_child(Engine())
""")


class IsolatedEngineTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        script = Path(folder.name) / "child.py"
        script.write_text(CHILD, encoding="utf-8")
        self.command = [sys.executable, str(script), str(WORKER)]
        self.engine = IsolatedEngine(TEMPLATE, self.command)
        self.addCleanup(lambda: self.engine.unload_model())

    def run_one(self, name="ok", engine=None, **options):
        return (engine or self.engine).transcribe(Path(name), Path("work"), max_audio_seconds=5, **options)

    def assertReleased(self):
        self.assertFalse(self.engine.model_loaded)
        self.assertTrue(self.engine.gpu_release_confirmed)

    def test_model_stays_warm_between_requests_and_release_means_exit(self):
        first = self.run_one(language="ru")
        self.assertEqual((first["text"], first["language"]), ("привет", "ru"))
        self.assertEqual(self.run_one()["pid"], first["pid"])
        self.assertTrue(self.engine.model_loaded)
        self.assertFalse(self.engine.gpu_release_confirmed)
        child = self.engine._child
        self.assertTrue(self.engine.unload_model())
        self.assertIsNotNone(child.poll())
        self.assertReleased()
        self.assertFalse(self.engine.unload_model())

    def test_tools_started_by_the_engine_do_not_block_on_the_protocol_pipe(self):
        self.assertEqual(self.run_one("tool", deadline=time.monotonic() + 12)["text"], "привет")

    def test_rejection_keeps_its_reason_and_releases(self):
        with self.assertRaisesRegex(CandidateRejected, "empty_transcript"):
            self.run_one("reject")
        self.assertReleased()

    def test_failure_reports_only_the_type(self):
        with self.assertRaises(RuntimeError) as caught:
            self.run_one("boom")
        self.assertEqual(str(caught.exception), "engine_child_failed:ValueError")
        self.assertReleased()

    def test_recovers_after_child_death(self):
        with self.assertRaisesRegex(RuntimeError, "engine_child_exited"):
            self.run_one("die")
        self.assertReleased()
        self.assertEqual(self.run_one()["text"], "привет")

    def test_deadline_kills_a_stuck_child(self):
        started = time.monotonic()
        with self.assertRaisesRegex(CandidateRejected, "deadline"):
            self.run_one("hang", deadline=time.monotonic() + 1.5)
        self.assertLess(time.monotonic() - started, 12)
        self.assertReleased()

    def test_child_is_recycled_after_its_request_limit(self):
        engine = IsolatedEngine(TEMPLATE, self.command, max_requests=2)
        self.addCleanup(lambda: engine.unload_model())
        pids = [self.run_one(engine=engine)["pid"] for _ in range(3)]
        self.assertEqual(pids[0], pids[1])
        self.assertNotEqual(pids[1], pids[2])


if __name__ == "__main__":
    unittest.main()
