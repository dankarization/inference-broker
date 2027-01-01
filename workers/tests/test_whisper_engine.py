"""Checks that need neither a GPU nor the speech libraries."""
from pathlib import Path
import sys
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "whisper"))
import whisper_gpu_engine as engine  # noqa: E402


class EngineTests(unittest.TestCase):
    def test_memory_requirement_follows_the_model_size(self):
        # Real file sizes; peaks measured on an RTX 3060.
        for size, measured_peak in ((1527906378, 1144), (3087284237, 2451)):
            with mock.patch.object(Path, "stat", return_value=mock.Mock(st_size=size)):
                required = engine.required_free_mib("model")
            self.assertGreater(required, measured_peak)
            self.assertLess(required, measured_peak + 512)

    def test_repetition_loop(self):
        self.assertTrue(engine.repetition_loop("спасибо за просмотр " * 20))
        self.assertFalse(engine.repetition_loop("Завтра в десять встреча с заказчиком, возьми договор."))


if __name__ == "__main__":
    unittest.main()
