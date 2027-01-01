"""Speech models for a machine without an NVIDIA card.

GigaAM runs on the processor (ONNX), Whisper medium on the built-in graphics
(whisper.cpp, Vulkan). Text checks, chunking and answers are the same code as on
the GPU workers; only the model calls differ.
"""
from __future__ import annotations

import gc
import hashlib
import io
import json
import socket
import subprocess
import time
import urllib.request
import uuid
import wave
from pathlib import Path
from types import SimpleNamespace

from gigaam_engine import CandidateRejected, GigaAMEngine
from whisper_gpu_engine import WhisperGPUEngine

RATE = 16000
MODEL_FILE = "ggml-medium-q8_0.bin"


class GigaAMOnnx:
    """GigaAM v3 RNN-T: log-mel features, one encoder run, greedy decoding."""

    MAX_SYMBOLS_PER_FRAME = 3

    def __init__(self, directory: Path, threads: int):
        import numpy as np
        import onnxruntime as rt

        self.np = np
        self.vocab = json.loads((directory / "vocab.json").read_text(encoding="utf-8"))
        self.blank = len(self.vocab)

        def session(name, count):
            options = rt.SessionOptions()
            options.intra_op_num_threads, options.inter_op_num_threads = count, 1
            return rt.InferenceSession(str(directory / f"v3_e2e_rnnt_{name}.onnx"), options,
                                       providers=["CPUExecutionProvider"])

        self.encoder = session("encoder", threads)
        self.decoder = session("decoder", 1)
        self.joint = session("joint", 1)
        # 64 HTK mel bands over a 320-sample Hann window, as in gigaam.preprocess.
        edges = 700 * (10 ** (np.linspace(0, 2595 * np.log10(1 + 8000 / 700), 66) / 2595) - 1)
        bins = np.linspace(0, 8000, 161)[:, None]
        rising = (bins - edges[:-2]) / (edges[1:-1] - edges[:-2])
        falling = (edges[2:] - bins) / (edges[2:] - edges[1:-1])
        self.mel = np.maximum(0, np.minimum(rising, falling)).astype(np.float32)
        self.window = (0.5 - 0.5 * np.cos(2 * np.pi * np.arange(320) / 320)).astype(np.float32)

    def _features(self, samples):
        np = self.np
        frames = np.lib.stride_tricks.sliding_window_view(samples, 320)[::160]
        power = np.abs(np.fft.rfft(frames * self.window, axis=1)) ** 2
        return np.log(np.clip(power @ self.mel, 1e-9, 1e9)).T[None].astype(np.float32)

    @staticmethod
    def _run(session, *values):
        return session.run(None, {node.name: value for node, value in zip(session.get_inputs(), values)})

    def transcribe(self, path: str) -> str:
        np = self.np
        with wave.open(path, "rb") as stream:
            samples = np.frombuffer(stream.readframes(stream.getnframes()), dtype="<i2")
        samples = samples.astype(np.float32) / 32768.0
        if len(samples) < 320:
            return ""
        features = self._features(samples)
        encoded, length = self._run(self.encoder, features, np.array([features.shape[2]], dtype=np.int64))[:2]
        label, predicted, pieces = self.blank, None, []
        hidden = cell = np.zeros((1, 1, 320), dtype=np.float32)
        for frame in range(min(int(np.ravel(length)[0]), encoded.shape[2])):
            for _ in range(self.MAX_SYMBOLS_PER_FRAME):
                if predicted is None:
                    predicted = self._run(self.decoder, np.array([[label]], dtype=np.int64), hidden, cell)
                scores = self._run(self.joint, encoded[:, :, frame:frame + 1], predicted[0].swapaxes(1, 2))[0]
                token = int(scores.ravel().argmax())
                if token == self.blank:
                    break
                pieces.append(self.vocab[token])
                label, hidden, cell, predicted = token, predicted[1], predicted[2], None
        return "".join(pieces).replace("\u2581", " ").strip()


class LaptopGigaAMEngine(GigaAMEngine):
    gpu_release_confirmed = True

    def __init__(self, model_dir: Path, *, ffmpeg="ffmpeg", threads=4):
        super().__init__(model_dir, ffmpeg=ffmpeg)
        self.threads = threads

    def _ensure_model(self):
        if self._model is None:
            self._model = GigaAMOnnx(self.cache_dir, self.threads)

    def unload_model(self):
        loaded, self._model = self._model is not None, None
        gc.collect()
        return loaded

    def _reset_memory_peak(self):
        pass

    def _memory_peak(self):
        return 0  # no video memory


class WhisperCpp:
    """whisper.cpp server as a child process, called like a faster-whisper model."""

    def __init__(self, binary: Path, model: Path, threads: int):
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
        self.url = f"http://127.0.0.1:{port}"
        self.model = self  # faster-whisper keeps its native model here
        self.process = subprocess.Popen(
            [str(binary), "-m", str(model), "--host", "127.0.0.1", "--port", str(port),
             "-t", str(threads), "-l", "auto"],
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        deadline = time.monotonic() + 60
        while True:
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=1):
                    return
            except OSError:
                if self.process.poll() is not None or time.monotonic() > deadline:
                    self.unload_model()
                    raise CandidateRejected("whisper_model_not_prepared") from None
                time.sleep(0.2)

    def unload_model(self):
        self.process.terminate()
        try:
            self.process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait(timeout=10)

    def transcribe(self, samples, *, language, beam_size, vad_filter, vad_parameters, initial_prompt):
        import numpy as np
        from faster_whisper.vad import SpeechTimestampsMap, VadOptions, get_speech_timestamps

        # The same speech detection as on the GPU worker: silence makes Whisper invent text.
        speech = get_speech_timestamps(samples, VadOptions(**vad_parameters))
        if not speech:
            return [], SimpleNamespace(language=language)
        spoken = np.concatenate([samples[part["start"]:part["end"]] for part in speech])
        answer = self._request(spoken, {
            "response_format": "verbose_json", "language": language or "auto",
            "beam_size": str(beam_size), "best_of": str(beam_size), "prompt": initial_prompt,
            "temperature": "0.0"})
        original, chunks, end_of_speech = SpeechTimestampsMap(speech, RATE), [], len(spoken) / RATE
        for row in answer["segments"]:
            start = min(max(0.0, float(row["start"])), end_of_speech)
            end = min(max(start, float(row["end"])), end_of_speech)
            if row["text"].strip():
                chunks.append(SimpleNamespace(
                    start=original.get_original_time(start),
                    end=original.get_original_time(end, is_end=True), text=row["text"]))
        return chunks, SimpleNamespace(language=language or answer.get("detected_language"))

    def _request(self, samples, fields):
        audio = io.BytesIO()
        with wave.open(audio, "wb") as stream:
            stream.setnchannels(1)
            stream.setsampwidth(2)
            stream.setframerate(RATE)
            stream.writeframes((samples.clip(-1, 1) * 32767).astype("<i2").tobytes())
        boundary = uuid.uuid4().hex
        parts = [f'--{boundary}\r\nContent-Disposition: form-data; name="{name}"\r\n\r\n{value}\r\n'.encode()
                 for name, value in fields.items()]
        parts += [f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="audio.wav"\r\n'
                  "Content-Type: audio/wav\r\n\r\n".encode(), audio.getvalue(),
                  f"\r\n--{boundary}--\r\n".encode()]
        request = urllib.request.Request(self.url + "/inference", data=b"".join(parts), headers={
            "Content-Type": "multipart/form-data; boundary=" + boundary})
        # The worker's own watchdog ends a request that runs too long.
        with urllib.request.urlopen(request, timeout=3600) as response:
            return json.loads(response.read())


class LaptopWhisperEngine(WhisperGPUEngine):
    """Whisper medium; timing is per phrase, not per word as on the GPU worker."""

    def __init__(self, model_dir: Path, glossary: Path, *, binary: Path, threads=4, **options):
        super().__init__(model_dir, glossary, min_free_mib=1, **options)
        self.model_id = "whisper-medium-q8-laptop-vulkan"
        self.binary, self.threads = Path(binary), threads
        import faster_whisper.vad  # noqa: F401 - loaded now: a failure later would lose a job
        self._revision = None

    def _ensure_model(self):
        if self._model is None:
            self._model = WhisperCpp(self.binary, self.model_dir / MODEL_FILE, self.threads)

    def transcribe(self, source, work_dir, *, recording_v2=False, language=None, **options):
        part = self._meeting_part(source) if recording_v2 else None
        try:
            result = super().transcribe(source, work_dir, language=language, **options)
        except CandidateRejected as error:
            if part is None or str(error) != "empty_transcript":
                raise
            result = {"model": self.model_id, "text": "", "segments": [],
                      "settings": {"language": language}}
        except (OSError, KeyError, ValueError) as error:
            raise CandidateRejected("worker_failure") from error
        result = dict(result, device="vulkan", compute_type="q8_0")
        if part is not None:
            result["native_timing"] = self._timing(result["segments"], *part)
        return result

    @staticmethod
    def _meeting_part(source):
        with wave.open(str(source), "rb") as wav:
            if (wav.getnchannels(), wav.getsampwidth(), wav.getframerate(), wav.getcomptype()) != (1, 2, RATE, "NONE"):
                raise CandidateRejected("recording_pcm_required")
            return wav.getnframes(), hashlib.sha256(Path(source).read_bytes()).hexdigest()

    def _timing(self, segments, samples, audio_sha256):
        rows, previous = [], 0
        for segment in segments:
            start = max(previous, min(round(segment["start"] * RATE), samples - 1))
            end = max(start + 1, min(round(segment["end"] * RATE), samples))
            rows.append({"start_sample": start, "end_sample": end, "text": segment["text"], "local_speaker": None})
            previous = start
        if self._revision is None:
            with (self.model_dir / MODEL_FILE).open("rb") as stream:
                self._revision = "sha256:" + hashlib.file_digest(stream, "sha256").hexdigest()
        return {"schema": "whisper-native-pcm-v2", "audio_sha256": audio_sha256, "sample_rate": RATE,
                "samples": samples, "processed_ranges": [[0, samples]], "backend": "whisper.cpp",
                "device": "vulkan", "model": self.model_id, "revision": self._revision,
                "method": "whisper_cpp_native_segments",
                "precision": "native_seconds_rounded_to_16k_samples_not_word_alignment",
                "segments": rows, "speaker_scope": "part_local_or_unknown", "no_speech": not rows}
