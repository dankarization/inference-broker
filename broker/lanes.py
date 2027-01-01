"""Voice jobs run beside the language model, one thread per voice worker.

Lane "llm" keeps the old rule: one Strata or Ollama job at a time. Every other
lane is one worker and takes its own jobs in order. Two workers also exist on
the laptop; short recordings go there first, because its models stay loaded.
"""
from contextlib import contextmanager
import json
import logging
import os
import threading
import time

from . import voice, voice_gpu
from .profiles import VOICE_PROFILE_NAMES

LOGGER = logging.getLogger("ollama_inference_broker.lanes")
LLM = "llm"
GIGAAM, WHISPER = "voice-gigaam-v1", "voice-whisper-gpu-v1"
VOICE_LANES = {
    "laptop-gigaam": (GIGAAM,),
    "laptop-whisper": (WHISPER,),
    "gpu-gigaam": (GIGAAM,),
    "gpu-whisper": (WHISPER,),
    "gpu-whisper-large": ("voice-whisper-gpu-large-v3-v1",),
    "gpu-diarization": ("voice-diarization-v1",),
    "contour": ("voice-contour-v1",),
    "cpu": ("voice-native-cpu-v1", "voice-wyoming-v1"),
}
assert {p for profiles in VOICE_LANES.values() for p in profiles} == VOICE_PROFILE_NAMES
TWIN = {"laptop-gigaam": "gpu-gigaam", "gpu-gigaam": "laptop-gigaam",
        "laptop-whisper": "gpu-whisper", "gpu-whisper": "laptop-whisper"}
# Encoded upload size: about 24 s of WAV or 4 minutes of Opus.
LAPTOP_FIRST_BYTES = 1_000_000
# About 12 minutes of WAV, 3-4 minutes of work. Longer audio waits for the GPU.
LAPTOP_MAX_BYTES = 32_000_000
PROBE_SECONDS = 30.0


def is_laptop(lane):
    return lane is not None and lane.startswith("laptop-")


def active_lanes():
    return [lane for lane in VOICE_LANES
            if not is_laptop(lane) or voice.laptop_worker(VOICE_LANES[lane][0])]


class GpuMemory:
    """Who may use the video memory that the language model leaves free.

    Requests are served in order, so a job that needs the whole card (Ollama)
    is not overtaken for ever by small voice jobs.
    """

    def __init__(self, total_mib):
        self.total = total_mib
        self.used = {}
        self._queue = []
        self._changed = threading.Condition()

    @contextmanager
    def reserve(self, name, mib, deadline):
        mib, ticket = min(mib, self.total), object()
        with self._changed:
            self._queue.append(ticket)
            try:
                while (self._queue[0] is not ticket or name in self.used
                       or sum(self.used.values()) + mib > self.total):
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError("no free GPU memory before the deadline")
                    self._changed.wait(remaining)
                self.used[name] = mib
            finally:
                self._queue.remove(ticket)
                self._changed.notify_all()
        try:
            yield
        finally:
            with self._changed:
                del self.used[name]
                self._changed.notify_all()


class Lanes:
    """Which worker answers now, and which of two workers takes a job."""

    def __init__(self, broker):
        self.broker = broker
        self.names = active_lanes()
        self.down = {}
        self._next_probe = {}
        self._recordings = {}
        self.laptop_recordings = os.environ.get("BROKER_LAPTOP_RECORDINGS", "").lower() == "true"

    def ready(self, lane):
        """Ask the worker, so that a job waits for it instead of failing."""
        if lane in ("contour", "cpu"):
            return True
        now = time.monotonic()
        if now < self._next_probe.get(lane, 0.0):
            return not self.down.get(lane)
        profile = VOICE_LANES[lane][0]
        try:
            if is_laptop(lane):
                voice.laptop_status(profile)
            else:
                voice_gpu.status(profile)
            self.down[lane] = False
            self._next_probe[lane] = now + 5.0
        except Exception as error:
            if not self.down.get(lane):
                LOGGER.warning("voice lane %s is not ready (%s)", lane, type(error).__name__)
            self.down[lane] = True
            self._next_probe[lane] = now + PROBE_SECONDS
            if not is_laptop(lane):
                try:
                    self.broker.wol.wake()
                except (OSError, ValueError):
                    pass
        return not self.down[lane]

    def _gpu_only(self, row):
        """A meeting part, while the voice gateway accepts only the GPU worker's."""
        if self.laptop_recordings:
            return False
        if row["id"] not in self._recordings:
            if len(self._recordings) > 1000:
                self._recordings.clear()
            try:
                payload = json.loads(self.broker.bodies.load(row["id"], row["payload"]))
                name = payload.get("filename")
            except (OSError, ValueError, AttributeError):
                name = None  # the normal path reports a broken body
            self._recordings[row["id"]] = name == "recording-v2.wav"
        return self._recordings[row["id"]]

    def takes(self, lane, row, busy):
        twin = TWIN.get(lane)
        if twin is None or twin not in self.names:
            return True
        if row["profile"] == WHISPER and self._gpu_only(row):
            return not is_laptop(lane)
        size = row["input_bytes"] or 0
        if size > LAPTOP_MAX_BYTES:
            return not is_laptop(lane)
        preferred = is_laptop(lane) == (size <= LAPTOP_FIRST_BYTES)
        return preferred or twin in busy or bool(self.down.get(twin))


class VoiceLane(threading.Thread):
    def __init__(self, lane, dispatcher):
        super().__init__(daemon=True, name=f"broker-{lane}")
        self.lane, self.dispatcher = lane, dispatcher

    def run(self):
        dispatcher = self.dispatcher
        while not dispatcher.stop_event.wait(dispatcher.interval):
            if dispatcher.drain_event.is_set():
                continue
            try:
                dispatcher.broker.dispatch_once(
                    dispatcher.allowed_sources, dispatcher.policy, lane=self.lane)
            except Exception as error:
                # Never log the message: it may quote a request.
                LOGGER.error("voice lane %s failed (%s)", self.lane, type(error).__name__)
                dispatcher.stop_event.wait(5.0)


def gpu_memory():
    return GpuMemory(int(os.environ.get("BROKER_VOICE_GPU_MIB", "3700")))
