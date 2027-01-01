"""Run a GPU engine in a child process so that unloading really frees VRAM.

CUDA libraries can keep device memory after a model object is deleted. A worker
that only drops its Python reference then reports "released" while the driver
still counts gigabytes against it. Here the model lives in a child process:
unloading means the child has exited, and only then is release reported.

Protocol: one JSON object per line on the child's stdin and stdout.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import queue
import subprocess
import threading
import time

from gigaam_engine import CandidateRejected

EXIT_TIMEOUT_SECONDS = 15
# A busy worker may never reach its idle timeout, so bound the child's life too.
MAX_REQUESTS_PER_CHILD = 200


class IsolatedEngine:
    """Same interface as the wrapped engine; `template` is never loaded here."""

    def __init__(self, template, child_command, *, max_requests=MAX_REQUESTS_PER_CHILD):
        self._template = template
        self._command = list(child_command)
        self._max_requests = int(max_requests)
        self._child = None
        self._requests = 0
        self.model_id = template.model_id
        self.supports_recording_v2 = template.supports_recording_v2
        self.supports_language_override = template.supports_language_override
        self.supported_languages = template.supported_languages
        self.gpu_release_confirmed = True
        self.unload_failed = False

    @property
    def model_loaded(self):
        return self._child is not None

    def _start(self):
        self._child = subprocess.Popen(
            self._command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            text=True, encoding="utf-8", bufsize=1,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        self._requests = 0
        self.gpu_release_confirmed = False

    def unload_model(self):
        child = self._child
        if child is None:
            return False
        try:
            # End of input is the exit signal. It reaches the real interpreter
            # even when `python.exe` is a venv launcher with its own child.
            try:
                child.stdin.close()
            except OSError:
                pass
            try:
                child.wait(timeout=EXIT_TIMEOUT_SECONDS)
            except subprocess.TimeoutExpired:
                _kill_tree(child)
                child.wait(timeout=EXIT_TIMEOUT_SECONDS)
        except Exception:
            self.unload_failed = True
            self.gpu_release_confirmed = False
            raise
        child.stdout.close()
        self._child = None
        self.gpu_release_confirmed = True
        self.unload_failed = False
        return True

    def transcribe(self, source, work_dir, *, max_audio_seconds, deadline=None,
                   observer=None, language=None, recording_v2=False):
        if self._child is not None and (
                self._child.poll() is not None or self._requests >= self._max_requests):
            self.unload_model()
        completed = False
        try:
            if self._child is None:
                self._start()
            self._requests += 1
            reply = self._exchange({
                "source": str(source), "work_dir": str(work_dir),
                "max_audio_seconds": max_audio_seconds,
                "seconds_left": None if deadline is None else deadline - time.monotonic(),
                "language": language, "recording_v2": bool(recording_v2),
            }, deadline)
            if "rejected" in reply:
                raise CandidateRejected(reply["rejected"])
            if "failed" in reply:
                raise RuntimeError("engine_child_failed:" + str(reply["failed"]))
            completed = True
            return reply["result"]
        finally:
            # A failed request must not pin the GPU, whatever state it left.
            if not completed:
                self.unload_model()

    def _exchange(self, request, deadline):
        child = self._child
        lines = queue.Queue(maxsize=1)
        threading.Thread(target=lambda: lines.put(_read_line(child.stdout)), daemon=True).start()
        try:
            child.stdin.write(json.dumps(request) + "\n")
            child.stdin.flush()
        except OSError as exc:
            raise RuntimeError("engine_child_exited") from exc
        try:
            line = lines.get(timeout=None if deadline is None else max(0.1, deadline - time.monotonic()))
        except queue.Empty:
            _kill_tree(child)
            raise CandidateRejected("inference deadline exceeded") from None
        if not line:
            raise RuntimeError("engine_child_exited")
        return json.loads(line)


def _read_line(stream):
    try:
        return stream.readline()
    except (OSError, ValueError):
        return ""


def _kill_tree(child):
    if os.name == "nt":
        subprocess.run(["taskkill", "/PID", str(child.pid), "/T", "/F"],
                       stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                       stderr=subprocess.DEVNULL, check=False)
    if child.poll() is None:
        child.kill()


def serve_child(engine):
    """Child side: answer requests until the parent closes stdin or dies."""
    # Take the pipes off the standard descriptors. Library prints must not
    # corrupt the protocol, and on Windows a pending read on an inherited stdin
    # blocks every process we start (ffmpeg, nvidia-smi).
    commands = os.fdopen(os.dup(0), "r", encoding="utf-8")
    replies = os.fdopen(os.dup(1), "w", encoding="utf-8", buffering=1)
    null = os.open(os.devnull, os.O_RDONLY)
    os.dup2(null, 0)
    os.close(null)
    os.dup2(2, 1)
    requests = queue.Queue()

    def read():
        for line in commands:
            requests.put(json.loads(line))
        # The parent is gone or wants the memory back. A native CUDA call cannot
        # be interrupted, so leave without unwinding.
        os._exit(0)

    threading.Thread(target=read, daemon=True).start()
    while True:
        request = requests.get()
        left = request["seconds_left"]
        try:
            reply = {"result": engine.transcribe(
                Path(request["source"]), Path(request["work_dir"]),
                max_audio_seconds=request["max_audio_seconds"],
                deadline=None if left is None else time.monotonic() + left,
                language=request["language"], recording_v2=request["recording_v2"])}
        except CandidateRejected as exc:
            reply = {"rejected": str(exc)}
        except Exception as exc:  # Only the type crosses over: no paths or speech.
            reply = {"failed": type(exc).__name__}
        replies.write(json.dumps(reply, ensure_ascii=False) + "\n")
        replies.flush()
