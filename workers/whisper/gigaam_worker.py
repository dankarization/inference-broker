#!/usr/bin/env python3
"""Authenticated, single-job GigaAM worker for the always-available MAIN-PC endpoint."""

from __future__ import annotations

import argparse
import hmac
from urllib.parse import urlsplit, parse_qs
import ipaddress
import json
import logging
import logging.handlers
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import uuid
import wave
from dataclasses import dataclass
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from gigaam_engine import CandidateRejected, GigaAMEngine, MODEL_ID
from isolated_engine import IsolatedEngine, serve_child


LOG = logging.getLogger("gigaam_worker")
SAFE_SUFFIX = re.compile(r"[^A-Za-z0-9.]+")
SAFE_FILENAME = re.compile(r"[^A-Za-z0-9._-]+")
HEADER_TIMEOUT_SECONDS = 15
HEADER_DEADLINE_SECONDS = 15
MAX_PREAUTH_REQUESTS = 32


class DeadlineHeaderReader:
    """Cap the whole request-line + header parse, not just each socket read."""

    def __init__(self, raw: Any, connection: socket.socket, deadline: float):
        self._raw = raw
        self._connection = connection
        self._deadline = deadline

    def readline(self, size: int = -1) -> bytes:
        remaining = self._deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("request header deadline exceeded")
        self._connection.settimeout(min(HEADER_TIMEOUT_SECONDS, remaining))
        return self._raw.readline(size)


def load_env_file(path: Path) -> None:
    if not path.is_file():
        raise FileNotFoundError(f"worker config is absent: {path}")
    for raw_line in path.read_text(encoding="utf-8-sig").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if "=" not in line:
            raise ValueError(f"invalid config line: {raw_line!r}")
        key, value = line.split("=", 1)
        key = key.strip()
        if not re.fullmatch(r"[A-Z0-9_]+", key):
            raise ValueError(f"invalid config key: {key!r}")
        os.environ[key] = value.strip()


def env_int(name: str, default: int, *, minimum: int) -> int:
    value = int(os.environ.get(name, str(default)))
    if value < minimum:
        raise ValueError(f"{name} must be at least {minimum}")
    return value


def parse_idle_shutdown_seconds() -> int:
    """Return zero for persistent mode or a safe positive idle window."""

    value = env_int("IDLE_SHUTDOWN_SECONDS", 0, minimum=0)
    if 0 < value < 60:
        raise ValueError("IDLE_SHUTDOWN_SECONDS must be 0 or at least 60")
    return value


def safe_filename(value: str | None) -> str:
    """Retain a useful file name while removing private paths and unsafe bytes."""

    name = (value or "audio.bin").replace("\\", "/").rsplit("/", 1)[-1]
    name = SAFE_FILENAME.sub("_", name).strip("._")[:128]
    return name or "audio.bin"


def log_event(level: int, event: str, **fields: Any) -> None:
    """Emit a compact metadata-only JSON event; transcripts and tokens stay out."""

    LOG.log(
        level,
        "gigaam_event=%s",
        json.dumps({"event": event, **fields}, ensure_ascii=False, separators=(",", ":"), sort_keys=True),
    )


def source_is_allowed(address: str, sources: tuple[ipaddress.IPv4Network, ...]) -> bool:
    """Fail closed unless the peer IPv4 address is in a configured source."""

    try:
        client_ip = ipaddress.IPv4Address(address)
    except ipaddress.AddressValueError:
        return False
    return any(client_ip in source for source in sources)


@dataclass(frozen=True)
class Config:
    bind_host: str
    port: int
    auth_token: str
    allowed_sources: tuple[ipaddress.IPv4Network, ...]
    cache_dir: Path
    temp_dir: Path
    ffmpeg: str
    idle_shutdown_seconds: int
    model_idle_seconds: int
    max_body_bytes: int
    upload_timeout_seconds: int
    max_audio_seconds: int
    inference_timeout_seconds: int

    @classmethod
    def from_environment(cls) -> "Config":
        token = os.environ.get("AUTH_TOKEN", "").strip()
        if len(token) < 32:
            raise ValueError("AUTH_TOKEN must contain at least 32 characters")
        raw_sources = os.environ.get("ALLOWED_SOURCES", "127.0.0.1/32")
        try:
            sources = tuple(
                ipaddress.IPv4Network(value.strip(), strict=False)
                for value in raw_sources.split(",")
                if value.strip()
            )
        except ValueError as exc:
            raise ValueError("ALLOWED_SOURCES must be comma-separated IPv4 addresses or CIDRs") from exc
        if not sources:
            raise ValueError("ALLOWED_SOURCES must contain at least one IPv4 address or CIDR")
        cache = os.environ.get("MODEL_CACHE_DIR", "").strip()
        if not cache:
            raise ValueError("MODEL_CACHE_DIR is required")
        try:
            user_home = Path.home()
        except RuntimeError:
            user_home = Path(tempfile.gettempdir())
        default_temp = Path(os.environ.get("LOCALAPPDATA") or user_home) / "OpenClawGigaAMWorker" / "tmp"
        return cls(
            bind_host=os.environ.get("BIND_HOST", "127.0.0.1").strip() or "127.0.0.1",
            port=env_int("PORT", 18080, minimum=1),
            auth_token=token,
            allowed_sources=sources,
            cache_dir=Path(cache),
            temp_dir=Path(os.environ.get("TEMP_DIR", str(default_temp))),
            ffmpeg=os.environ.get("FFMPEG", "ffmpeg.exe").strip() or "ffmpeg.exe",
            idle_shutdown_seconds=parse_idle_shutdown_seconds(),
            model_idle_seconds=env_int("MODEL_IDLE_SECONDS", 300, minimum=0),
            max_body_bytes=env_int("MAX_BODY_MB", 512, minimum=1) * 1024 * 1024,
            upload_timeout_seconds=env_int("UPLOAD_TIMEOUT_SECONDS", 300, minimum=5),
            max_audio_seconds=env_int("MAX_AUDIO_SECONDS", 7200, minimum=60),
            inference_timeout_seconds=env_int("INFERENCE_TIMEOUT_SECONDS", 840, minimum=60),
        )


def receive_body(
    source: Any,
    destination: Any,
    *,
    length: int,
    connection: socket.socket,
    timeout_seconds: int,
) -> None:
    """Copy exactly length bytes under both per-read and overall deadlines."""

    deadline = time.monotonic() + timeout_seconds
    previous_timeout = connection.gettimeout()
    remaining = length
    try:
        while remaining:
            seconds_left = deadline - time.monotonic()
            if seconds_left <= 0:
                raise CandidateRejected("upload deadline exceeded")
            connection.settimeout(min(10.0, seconds_left))
            try:
                block = source.read(min(1024 * 1024, remaining))
            except (TimeoutError, socket.timeout) as exc:
                raise CandidateRejected("upload deadline exceeded") from exc
            if not block:
                raise CandidateRejected("upload ended before Content-Length")
            destination.write(block)
            remaining -= len(block)
    finally:
        connection.settimeout(previous_timeout)


WATCHDOG_SCRIPT = r"""
import ctypes
import os
import signal
import sys
import time

pid = int(sys.argv[1])
timeout_ms = int(sys.argv[2])
if os.name == "nt":
    kernel32 = ctypes.windll.kernel32
    from ctypes import wintypes

    kernel32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    kernel32.OpenProcess.restype = wintypes.HANDLE
    kernel32.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
    kernel32.WaitForSingleObject.restype = wintypes.DWORD
    kernel32.TerminateProcess.argtypes = [wintypes.HANDLE, wintypes.UINT]
    kernel32.TerminateProcess.restype = wintypes.BOOL
    kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
    kernel32.CloseHandle.restype = wintypes.BOOL
    handle = kernel32.OpenProcess(0x00100001, False, pid)
    if not handle:
        raise SystemExit(2)
    try:
        outcome = kernel32.WaitForSingleObject(handle, timeout_ms)
        if outcome == 0x00000102:
            # TerminateProcess leaves child processes (notably ffmpeg) alive.
            # taskkill /T includes the worker's complete descendant tree.
            completed = __import__("subprocess").run(
                ["taskkill", "/PID", str(pid), "/T", "/F"],
                stdin=__import__("subprocess").DEVNULL,
                stdout=__import__("subprocess").DEVNULL,
                stderr=__import__("subprocess").DEVNULL,
                check=False,
            )
            # Keep the service deadline authoritative even if taskkill is
            # unavailable or cannot reap descendants. The direct handle can
            # still terminate this worker, allowing the next task start to
            # create a clean listener.
            if completed.returncode != 0 and not kernel32.TerminateProcess(handle, 1):
                raise SystemExit(3)
        if outcome == 0xFFFFFFFF:
            raise SystemExit(4)
    finally:
        kernel32.CloseHandle(handle)
else:
    time.sleep(timeout_ms / 1000)
    try:
        os.kill(pid, signal.SIGTERM)
    except ProcessLookupError:
        pass
"""


def start_process_deadline(
    deadline: float,
    *,
    popen_factory: Any = subprocess.Popen,
) -> Any:
    """Start a GIL-independent process watchdog for blocking CUDA calls."""

    seconds_left = deadline - time.monotonic()
    if seconds_left <= 0:
        raise CandidateRejected("inference deadline exceeded")
    timeout_ms = max(1, round(seconds_left * 1000))
    return popen_factory(
        [sys.executable, "-c", WATCHDOG_SCRIPT, str(os.getpid()), str(timeout_ms)],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        close_fds=True,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    )


def stop_process_deadline(watchdog: Any) -> None:
    if watchdog.poll() is not None:
        return
    watchdog.terminate()
    try:
        watchdog.wait(timeout=5)
    except subprocess.TimeoutExpired:
        watchdog.kill()
        watchdog.wait(timeout=5)


def cleanup_stale_jobs(temp_dir: Path) -> None:
    """Remove exact worker job directories left by a hard process timeout."""

    for child in temp_dir.iterdir():
        if child.name.startswith("job-") and child.is_dir() and not child.is_symlink():
            shutil.rmtree(child, ignore_errors=True)


def check_listener_available(bind_host: str, port: int) -> None:
    """Prove the configured address is local and its port can be bound."""

    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            probe.bind((bind_host, port))
    except OSError as exc:
        raise CandidateRejected(f"configured listener is unavailable: {bind_host}:{port}: {exc}") from exc


def check_ffmpeg(ffmpeg: str) -> None:
    """Decode a tiny WAV so PATH-only or broken shims fail preflight."""

    executable = shutil.which(ffmpeg)
    if not executable:
        raise CandidateRejected(f"ffmpeg is absent: {ffmpeg}")
    try:
        with tempfile.TemporaryDirectory(prefix="gigaam-ffmpeg-check-") as directory:
            probe = Path(directory) / "silence.wav"
            with wave.open(str(probe), "wb") as stream:
                stream.setnchannels(1)
                stream.setsampwidth(2)
                stream.setframerate(16_000)
                stream.writeframes(b"\x00\x00" * 800)
            completed = subprocess.run(
                [
                    executable,
                    "-hide_banner",
                    "-loglevel",
                    "error",
                    "-nostdin",
                    "-i",
                    str(probe),
                    "-f",
                    "null",
                    "-",
                ],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                check=False,
                timeout=15,
            )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise CandidateRejected(f"ffmpeg execution failed: {exc}") from exc
    if completed.returncode != 0:
        raise CandidateRejected(f"ffmpeg smoke conversion exited {completed.returncode}")


def check_model_inference(engine: GigaAMEngine) -> None:
    """Run one tiny forward pass so loadable but incompatible models fail preflight."""

    with tempfile.TemporaryDirectory(prefix="gigaam-model-check-") as directory:
        probe = Path(directory) / "silence.wav"
        with wave.open(str(probe), "wb") as stream:
            stream.setnchannels(1)
            stream.setsampwidth(2)
            stream.setframerate(16_000)
            stream.writeframes(b"\x00\x00" * 16_000)
        engine._ensure_model()
        assert engine._model is not None
        try:
            engine._model.transcribe(str(probe))
        except Exception as exc:
            raise CandidateRejected(f"model inference smoke test failed: {exc}") from exc


class Activity:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._last_activity = time.monotonic()
        self._active_jobs = 0
        self._stopping = False

    def try_job_started(self) -> bool:
        with self._lock:
            if self._stopping:
                return False
            self._active_jobs += 1
            self._last_activity = time.monotonic()
            return True

    def job_finished(self) -> None:
        with self._lock:
            self._active_jobs = max(0, self._active_jobs - 1)
            self._last_activity = time.monotonic()

    def snapshot(self) -> tuple[int, float, bool]:
        with self._lock:
            return (
                self._active_jobs,
                max(0.0, time.monotonic() - self._last_activity),
                self._stopping,
            )

    def stop_admission(self):
        with self._lock:
            self._stopping = True

    def claim_idle_shutdown(self, idle_shutdown_seconds: int) -> bool:
        """Atomically stop admitting work once the idle deadline is reached."""

        with self._lock:
            idle_seconds = max(0.0, time.monotonic() - self._last_activity)
            if (
                idle_shutdown_seconds == 0
                or self._stopping
                or self._active_jobs
                or idle_seconds < idle_shutdown_seconds
            ):
                return False
            self._stopping = True
            return True


def previous_process_exited(pid: int) -> bool:
    if pid <= 0 or pid == os.getpid():
        return False
    if os.name == "nt":
        import ctypes
        from ctypes import wintypes
        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
        kernel.OpenProcess.restype = wintypes.HANDLE
        kernel.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
        kernel.WaitForSingleObject.restype = wintypes.DWORD
        kernel.CloseHandle.argtypes = [wintypes.HANDLE]
        handle = kernel.OpenProcess(0x00100000, False, pid)  # SYNCHRONIZE, never terminate
        if not handle:
            return ctypes.get_last_error() == 87  # nonexistent PID; denied is unknown
        try:
            return kernel.WaitForSingleObject(handle, 0) == 0
        finally:
            kernel.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    except OSError:
        pass
    return False


class WorkerServer(ThreadingHTTPServer):
    daemon_threads = True
    # On Windows this would let two workers share the port; elsewhere a restart needs it.
    allow_reuse_address = os.name != "nt"

    def __init__(self, address: tuple[str, int], config: Config, *, engine=None, model_id=MODEL_ID, track_requests=False):
        super().__init__(address, RequestHandler)
        self.config = config
        self.engine = engine if engine is not None else GigaAMEngine(config.cache_dir, ffmpeg=config.ffmpeg)
        self.model_id = model_id
        self.track_requests = track_requests
        self.last_request_id = None
        self.last_request_gpu_released = False
        self.state_lock = threading.RLock()
        self.monitor_stop = threading.Event()
        self.restart_required = False
        self.job_lock = threading.Lock()
        self.activity = Activity()
        self._request_slots = threading.BoundedSemaphore(MAX_PREAUTH_REQUESTS)
        state_path = config.temp_dir / "request-state.json"
        if track_requests or state_path.exists():
            config.temp_dir.mkdir(parents=True, exist_ok=True)
            if state_path.exists():
                state = json.loads(state_path.read_text(encoding="utf-8"))
                request_id = state["request_id"]
                if request_id is not None and str(uuid.UUID(request_id)) != request_id:
                    raise ValueError("invalid durable request identity")
                self.last_request_id = request_id
                old_pid = int(state["pid"])
                exited = previous_process_exited(old_pid)
                self.last_request_gpu_released = bool(
                    (state["released"] is True or exited)
                    and not self.engine.model_loaded
                    and getattr(self.engine, "gpu_release_confirmed", False) is True
                )

    def publish_request_state(self, request_id: str, released: bool) -> None:
        """Publish the request identity and release proof as one durable unit."""
        with self.state_lock:
            released = bool(released and not self.restart_required)
            try:
                destination = self.config.temp_dir / "request-state.json"
                if self.track_requests or request_id is not None or destination.exists():
                    self.config.temp_dir.mkdir(parents=True, exist_ok=True)
                    temporary = destination.with_suffix(".part")
                    with temporary.open("w", encoding="utf-8") as stream:
                        if os.name != "nt": os.chmod(temporary, 0o600)
                        json.dump({"request_id": request_id, "released": released,
                                   "pid": os.getpid()}, stream)
                        stream.flush(); os.fsync(stream.fileno())
                    os.replace(temporary, destination)
                    if os.name != "nt":
                        fd = os.open(self.config.temp_dir, os.O_RDONLY)
                        try: os.fsync(fd)
                        finally: os.close(fd)
            except Exception:
                self.require_restart(request_id)
                raise
            self.last_request_id = request_id
            self.last_request_gpu_released = released

    def require_restart(self, request_id):
        """Fail closed in memory when durable state/native release is unknown."""
        with self.state_lock:
            already_stopping = self.restart_required
            self.last_request_id = request_id
            self.last_request_gpu_released = False
            self.restart_required = True
            self.activity.stop_admission()
            self.monitor_stop.set()
            if not already_stopping:
                threading.Thread(target=self.shutdown, daemon=True).start()

    def complete_job_activity(self, request_id):
        with self.state_lock:
            try:
                # Mandatory mode controls admission, not durable ownership.
                # A legacy request clears old identity, including its journal.
                self.publish_request_state(request_id,
                    getattr(self.engine,'gpu_release_confirmed',False) is True
                    and not self.engine.model_loaded)
                if ((self.track_requests or request_id is not None)
                        and not self.engine.model_loaded
                        and getattr(self.engine,'gpu_release_confirmed',False) is not True):
                    self.require_restart(request_id)
            except Exception as error:
                self.require_restart(request_id)
                LOG.error('request state finalization failed (%s)', type(error).__name__)
            finally:
                # Disk failure is never an active inference. This must run
                # even when journal publication/property access failed.
                self.activity.job_finished()

    def close_engine(self):
        """Drain inference before unloading on shutdown (request threads are daemon)."""
        self.activity.stop_admission()
        with self.job_lock, self.state_lock:
            self.engine.unload_model()
            if self.last_request_id:
                self.publish_request_state(self.last_request_id,
                    not self.engine.model_loaded and getattr(self.engine,'gpu_release_confirmed',False) is True)

    def server_close(self) -> None:
        self.monitor_stop.set()
        super().server_close()

    def get_request(self) -> tuple[socket.socket, tuple[str, int]]:
        """Bound header parsing before authorization creates handler pressure."""

        request, client_address = super().get_request()
        request.settimeout(HEADER_TIMEOUT_SECONDS)
        return request, client_address

    def process_request(self, request: socket.socket, client_address: tuple[str, int]) -> None:
        """Keep slow pre-auth clients from creating an unbounded thread count."""
        if not self._request_slots.acquire(blocking=False):
            request.close()
            return
        super().process_request(request, client_address)

    def process_request_thread(
        self, request: socket.socket, client_address: tuple[str, int]
    ) -> None:
        try:
            super().process_request_thread(request, client_address)
        finally:
            self._request_slots.release()


class RequestHandler(BaseHTTPRequestHandler):
    server: WorkerServer
    protocol_version = "HTTP/1.1"
    server_version = "OpenClawGigaAM/1"

    def handle_one_request(self) -> None:
        deadline = time.monotonic() + HEADER_DEADLINE_SECONDS
        original = self.rfile
        try:
            self.rfile = DeadlineHeaderReader(original, self.connection, deadline)
            self.raw_requestline = self.rfile.readline(65537)
            if not self.raw_requestline:
                self.close_connection = True
                return
            if len(self.raw_requestline) > 65536:
                self.requestline = ""
                self.request_version = ""
                self.command = ""
                self.send_error(HTTPStatus.REQUEST_URI_TOO_LONG)
                return
            if not self.parse_request():
                return
        except TimeoutError:
            self.close_connection = True
            return
        finally:
            self.rfile = original
            # A pre-auth slot belongs to the complete TCP connection, so never
            # let HTTP/1.1 keep-alive retain one past this single request.
            self.close_connection = True
        method = getattr(self, "do_" + self.command, None)
        if method is None:
            self.send_error(HTTPStatus.NOT_IMPLEMENTED, f"Unsupported method ({self.command})")
            return
        method()

    def log_message(self, format_string: str, *args: object) -> None:
        LOG.info("%s - %s", self.client_address[0], format_string % args)

    def _json(self, status: HTTPStatus, payload: dict[str, Any]) -> int:
        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        self.send_response(status.value)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)
        return len(body)

    def _authorized(self) -> bool:
        if not source_is_allowed(self.client_address[0], self.server.config.allowed_sources):
            self._json(HTTPStatus.FORBIDDEN, {"error": "client_not_allowed"})
            return False
        header = self.headers.get("Authorization", "")
        expected = f"Bearer {self.server.config.auth_token}"
        if not hmac.compare_digest(header, expected):
            self._json(HTTPStatus.UNAUTHORIZED, {"error": "unauthorized"})
            return False
        return True

    def do_GET(self) -> None:
        if not self._authorized():
            return
        if urlsplit(self.path).path != "/v1/status":
            self._json(HTTPStatus.NOT_FOUND, {"error": "not_found"})
            return
        with self.server.state_lock:
            active_jobs, idle_seconds, stopping = self.server.activity.snapshot()
            model_loaded = self.server.engine.model_loaded
            last_request_id = self.server.last_request_id
            gpu_released = self.server.last_request_gpu_released
        self._json(
            HTTPStatus.OK,
            {
                "status": ("stopping" if stopping else "restart_required"
                           if (self.server.track_requests and not active_jobs and not model_loaded
                               and getattr(self.server.engine,"gpu_release_confirmed",False) is not True)
                           else "ready"),
                "gpu_release_confirmed": getattr(self.server.engine,"gpu_release_confirmed",False) is True,
                "model_usable": getattr(self.server.engine,"unload_failed",False) is not True,
                "model": self.server.model_id,
                "model_loaded": model_loaded,
                "active_jobs": active_jobs,
                "request_tracking": self.server.track_requests,
                "recording_native_pcm_v2": bool(getattr(self.server.engine, "supports_recording_v2", False)),
                "request_owned_release": True,
                "language_override": bool(getattr(self.server.engine, "supports_language_override", False)),
                "last_request_id": last_request_id,
                "last_request_gpu_released": gpu_released,
                "model_idle_seconds": self.server.config.model_idle_seconds,
                "model_idle_remaining_seconds": (
                    max(0, round(self.server.config.model_idle_seconds - idle_seconds))
                    if model_loaded and not active_jobs and self.server.config.model_idle_seconds
                    else None
                ),
                "idle_shutdown_seconds": self.server.config.idle_shutdown_seconds,
                "idle_remaining_seconds": (
                    max(0, round(self.server.config.idle_shutdown_seconds - idle_seconds))
                    if self.server.config.idle_shutdown_seconds
                    else None
                ),
            },
        )

    def do_POST(self) -> None:
        if not self._authorized():
            return
        if urlsplit(self.path).path == "/v1/release":
            if not self.server.job_lock.acquire(blocking=False):
                self._json(HTTPStatus.CONFLICT, {"error": "active_inference"})
                return
            try:
                if ((self.server.track_requests or self.server.last_request_id is not None)
                        and (not self.server.last_request_id
                        or self.headers.get("X-Request-Id") != self.server.last_request_id)):
                    self._json(HTTPStatus.CONFLICT, {"error": "request_owner_mismatch"})
                    return
                active_jobs, _idle_seconds, stopping = self.server.activity.snapshot()
                if stopping or active_jobs:
                    self._json(HTTPStatus.CONFLICT, {"error": "active_inference"})
                    return
                try:
                    self.server.engine.unload_model()
                except Exception:
                    self.server.publish_request_state(self.server.last_request_id, False)
                    self._json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": "release_unconfirmed"})
                    return
                released = (not self.server.engine.model_loaded and
                             getattr(self.server.engine, "gpu_release_confirmed", False))
                self.server.publish_request_state(self.server.last_request_id, released)
                self._json(HTTPStatus.OK, {"gpu_released": released})
            finally:
                self.server.job_lock.release()
            return
        if urlsplit(self.path).path != "/v1/transcribe":
            self._json(HTTPStatus.NOT_FOUND, {"error": "not_found"})
            return
        if getattr(self.server.engine,"unload_failed",False) is True:
            self._json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "model_release_required"})
            return
        language = parse_qs(urlsplit(self.path).query, keep_blank_values=True).get("language", [None])
        if len(language) != 1 or (language[0] not in (None, "auto") and not re.fullmatch(r"[a-z]{2,3}", language[0])):
            self._json(HTTPStatus.BAD_REQUEST, {"error":"unsupported_language"})
            return
        language = None if language[0] in (None, "auto") else language[0]
        supports_language = bool(getattr(self.server.engine, "supports_language_override", False))
        if language is not None and not supports_language:
            self._json(HTTPStatus.BAD_REQUEST, {"error":"language_override_unsupported"})
            return
        if language is not None and supports_language:
            supported = getattr(self.server.engine, "supported_languages", None)
            if not isinstance(supported, (set, frozenset, tuple, list)) or language not in supported:
                self._json(HTTPStatus.BAD_REQUEST, {"error":"unsupported_language"})
                return
        recording_v2 = safe_filename(self.headers.get("X-Filename")) == "recording-v2.wav"
        if recording_v2 and not getattr(self.server.engine, "supports_recording_v2", False):
            self._json(HTTPStatus.BAD_REQUEST, {"error": "recording_v2_unsupported"})
            return
        request_id = self.headers.get("X-Request-Id")
        if self.server.track_requests or request_id is not None:
            try:
                if str(uuid.UUID(request_id or "")) != request_id:
                    raise ValueError
            except ValueError:
                self._json(HTTPStatus.BAD_REQUEST, {"error": "request_id_required"})
                return
        if not self.server.job_lock.acquire(blocking=False):
            log_event(logging.INFO, "transcribe_finished", source_ip=self.client_address[0], status="busy", http_status=429)
            self._json(HTTPStatus.TOO_MANY_REQUESTS, {"error": "worker_busy"})
            return
        with self.server.state_lock:
            previous_owner = self.server.last_request_id
            if ((self.server.track_requests or previous_owner is not None)
                    and self.server.engine.model_loaded
                    and (previous_owner is None or (request_id != previous_owner
                         and self.headers.get('X-Previous-Request-Id') != previous_owner))):
                self.server.job_lock.release()
                self._json(HTTPStatus.CONFLICT, {'error':'request_owner_mismatch'})
                return
        if not self.server.activity.try_job_started():
            self.server.job_lock.release()
            log_event(logging.INFO, "transcribe_finished", source_ip=self.client_address[0], status="stopping", http_status=503)
            self._json(HTTPStatus.SERVICE_UNAVAILABLE, {"error": "worker_stopping"})
            return
        job_dir: Path | None = None
        job_id = uuid.uuid4().hex[:12]
        started = time.monotonic()
        source_ip = self.client_address[0]
        filename = safe_filename(self.headers.get("X-Filename"))
        suffix = Path(filename).suffix[:16]
        suffix = SAFE_SUFFIX.sub("", suffix) or ".bin"
        try:
            # Publish before upload/inference even for optional-ID callers;
            # a process crash must not discard the accepted request's owner.
            self.server.publish_request_state(request_id, False)
            raw_length = self.headers.get("Content-Length")
            try:
                length = int(raw_length or "")
            except ValueError:
                self._json(HTTPStatus.LENGTH_REQUIRED, {"error": "content_length_required"})
                return
            if length <= 0 or length > self.server.config.max_body_bytes:
                self._json(HTTPStatus.REQUEST_ENTITY_TOO_LARGE, {"error": "body_size_rejected"})
                return
            log_event(
                logging.INFO,
                "transcribe_started",
                job_id=job_id,
                source_ip=source_ip,
                filename=filename,
                file_type=suffix.lstrip(".").lower(),
                file_size_bytes=length,
            )
            self.server.config.temp_dir.mkdir(parents=True, exist_ok=True)
            job_dir = Path(tempfile.mkdtemp(prefix=f"job-{uuid.uuid4().hex[:8]}-", dir=self.server.config.temp_dir))
            source = job_dir / f"source{suffix}"
            with source.open("wb") as stream:
                receive_body(
                    self.rfile,
                    stream,
                    length=length,
                    connection=self.connection,
                    timeout_seconds=self.server.config.upload_timeout_seconds,
                )
            log_event(logging.INFO, "upload_received", job_id=job_id, file_size_bytes=length)
            deadline = time.monotonic() + self.server.config.inference_timeout_seconds
            watchdog = start_process_deadline(deadline)
            try:
                result = self.server.engine.transcribe(
                    source,
                    job_dir / "work",
                    max_audio_seconds=self.server.config.max_audio_seconds,
                    deadline=deadline,
                    observer=lambda event, fields: log_event(
                        logging.WARNING if fields.get("decision") == "rejected_no_safe_silence" else logging.INFO,
                        event,
                        job_id=job_id,
                        **fields,
                    ),
                    **({"language":language} if supports_language else {}),
                    **({"recording_v2": True} if recording_v2 else {}),
                )
            finally:
                stop_process_deadline(watchdog)
            response_size_bytes = self._json(HTTPStatus.OK, result)
            log_event(
                logging.INFO,
                "transcribe_finished",
                job_id=job_id,
                status="success",
                http_status=200,
                elapsed_seconds=round(time.monotonic() - started, 3),
                transcript_characters=len(result.get("text", "")),
                segment_count=len(result.get("segments", [])),
                response_size_bytes=response_size_bytes,
            )
        except CandidateRejected as exc:
            response_size_bytes = self._json(
                HTTPStatus.UNPROCESSABLE_ENTITY,
                {"error": "candidate_rejected", "detail": str(exc)},
            )
            log_event(
                logging.WARNING,
                "transcribe_finished",
                job_id=job_id,
                status="candidate_rejected",
                http_status=422,
                elapsed_seconds=round(time.monotonic() - started, 3),
                response_size_bytes=response_size_bytes,
            )
        except Exception as exc:
            response_size_bytes = self._json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": "worker_failure"})
            log_event(
                logging.ERROR,
                "transcribe_finished",
                job_id=job_id,
                status="worker_failure",
                http_status=500,
                elapsed_seconds=round(time.monotonic() - started, 3),
                error_type=type(exc).__name__,
                response_size_bytes=response_size_bytes,
            )
        finally:
            try:
                if job_dir is not None:
                    shutil.rmtree(job_dir, ignore_errors=True)
            finally:
                try: self.server.complete_job_activity(request_id)
                finally: self.server.job_lock.release()


def idle_monitor(server: WorkerServer) -> None:
    while True:
        time.sleep(min(10, max(1, server.config.idle_shutdown_seconds // 10)))
        if server.activity.claim_idle_shutdown(server.config.idle_shutdown_seconds):
            LOG.info("idle timeout reached; stopping GigaAM worker")
            server.shutdown()
            return


def unload_idle_model(server: WorkerServer) -> bool:
    """Unload only after the idle deadline, serialized with request admission."""
    if not server.config.model_idle_seconds or not server.job_lock.acquire(blocking=False):
        return False
    try:
        active_jobs, idle_seconds, stopping = server.activity.snapshot()
        if stopping or active_jobs or idle_seconds < server.config.model_idle_seconds:
            return False
        if server.engine.unload_model():
            released = bool(
                not server.engine.model_loaded
                and getattr(server.engine, "gpu_release_confirmed", False) is True
            )
            server.publish_request_state(server.last_request_id, released)
            LOG.info("model idle timeout reached; unloaded GigaAM model")
            return True
        return False
    finally:
        server.job_lock.release()


def model_idle_monitor(server: WorkerServer) -> None:
    while not server.monitor_stop.wait(min(10, max(0.05, server.config.model_idle_seconds / 10))):
        try:
            unload_idle_model(server)
        except Exception as error:
            LOG.error("model idle unload failed (%s)", type(error).__name__)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env", type=Path, required=True)
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--skip-listener-check", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--child", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.skip_listener_check and not args.check:
        parser.error("--skip-listener-check requires --check")
    load_env_file(args.env)
    config = Config.from_environment()
    if args.child:
        serve_child(GigaAMEngine(config.cache_dir, ffmpeg=config.ffmpeg))
    log_path = args.env.parent / "gigaam-worker.log"
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        handlers=[
            logging.StreamHandler(),
            logging.handlers.RotatingFileHandler(
                log_path, encoding="utf-8", maxBytes=5 * 1024 * 1024, backupCount=3
            ),
        ],
    )
    if args.check:
        if not args.skip_listener_check:
            check_listener_available(config.bind_host, config.port)
        watchdog = start_process_deadline(time.monotonic() + config.inference_timeout_seconds)
        try:
            engine = GigaAMEngine(config.cache_dir, ffmpeg=config.ffmpeg)
            check_ffmpeg(config.ffmpeg)
            check_model_inference(engine)
        finally:
            stop_process_deadline(watchdog)
        print(json.dumps({"ok": True, "model": MODEL_ID, "cache": str(config.cache_dir)}))
        return 0
    engine = IsolatedEngine(GigaAMEngine(config.cache_dir, ffmpeg=config.ffmpeg),
                            [sys.executable, str(Path(__file__).resolve()),
                             "--env", str(args.env.resolve()), "--child"])
    server = WorkerServer((config.bind_host, config.port), config, engine=engine,
                          track_requests=os.environ.get("VOICE_WORKER_REQUEST_TRACKING", "0") == "1")
    config.temp_dir.mkdir(parents=True, exist_ok=True)
    cleanup_stale_jobs(config.temp_dir)
    if config.idle_shutdown_seconds:
        monitor = threading.Thread(target=idle_monitor, args=(server,), name="idle-shutdown", daemon=True)
        monitor.start()
    if config.model_idle_seconds:
        model_monitor = threading.Thread(target=model_idle_monitor, args=(server,), name="model-idle", daemon=True)
        model_monitor.start()
    LOG.info("GigaAM worker listening on %s:%d", config.bind_host, config.port)
    try:
        server.serve_forever(poll_interval=0.5)
    finally:
        server.server_close()
        server.close_engine()
    return 1 if server.restart_required else 0


if __name__ == "__main__":
    raise SystemExit(main())
