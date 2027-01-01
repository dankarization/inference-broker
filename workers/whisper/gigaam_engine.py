"""Fail-closed GigaAM v3 long-form engine with lazy model loading."""

from __future__ import annotations

from functools import lru_cache
import gc
import re
import subprocess
import time
import wave
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Iterable


MODEL_ID = "gigaam-v3-e2e-rnnt"
MODEL_NAME = "v3_e2e_rnnt"
SAMPLE_RATE = 16_000
SAMPLE_WIDTH_BYTES = 2
MIN_CORE_SECONDS = 12.0
# GigaAM's native ``transcribe`` API accepts PCM inputs up to and including
# 25 seconds (see the upstream model's LONGFORM_THRESHOLD).  There is no
# quality or safety reason to keep our own planner below that documented
# bound: doing so multiplied jobs into ~19-second windows.  Long-form VAD is
# an optional upstream feature; the fixed fallback below must remain valid on
# the installed short-form runtime too.
TARGET_CORE_SECONDS = 25.0
MAX_CORE_SECONDS = 25.0
MAX_MODEL_SECONDS = 25.0
MIN_CORE_SAMPLES = int(MIN_CORE_SECONDS * SAMPLE_RATE)
TARGET_CORE_SAMPLES = int(TARGET_CORE_SECONDS * SAMPLE_RATE)
MAX_CORE_SAMPLES = int(MAX_CORE_SECONDS * SAMPLE_RATE)
MAX_MODEL_SAMPLES = int(MAX_MODEL_SECONDS * SAMPLE_RATE)
SILENCE_DURATION_SECONDS = 0.6
SILENCE_NOISE_DB = -35.0
WORD_RE = re.compile(r"(?=[\w-]*[^\W_])[\w-]+", flags=re.UNICODE)


class CandidateRejected(RuntimeError):
    """The complete candidate is unsafe and must not be returned."""


@dataclass(frozen=True)
class Silence:
    start_sample: int
    end_sample: int

    @property
    def duration_samples(self) -> int:
        return self.end_sample - self.start_sample


@dataclass(frozen=True)
class CoreWindow:
    index: int
    start_sample: int
    end_sample: int

    @property
    def duration_samples(self) -> int:
        return self.end_sample - self.start_sample


def _run(
    command: list[str],
    *,
    timeout: float = 600,
    input_path: Path | None = None,
) -> subprocess.CompletedProcess[str]:
    input_stream = None
    try:
        if input_path is not None:
            input_stream = Path(input_path).open("rb")
        return subprocess.run(
            command,
            capture_output=True,
            text=True,
            check=True,
            timeout=timeout,
            stdin=input_stream,
        )
    except FileNotFoundError as exc:
        raise CandidateRejected(f"required binary is absent: {command[0]}") from exc
    except OSError as exc:
        raise CandidateRejected(f"media input is unreadable: {exc}") from exc
    except subprocess.TimeoutExpired as exc:
        raise CandidateRejected("media preprocessing timed out") from exc
    except subprocess.CalledProcessError as exc:
        detail = (exc.stderr or exc.stdout or "").strip()[-600:]
        raise CandidateRejected(f"media preprocessing failed: {detail}") from exc
    finally:
        if input_stream is not None:
            input_stream.close()


def canonicalize(
    source: Path,
    target: Path,
    ffmpeg: str,
    *,
    max_audio_seconds: int,
    timeout: float = 600,
    audio_filter: str | None = None,
) -> None:
    demuxer = detect_demuxer(source)
    input_options: list[str] = []
    if demuxer == "mov":
        # FFmpeg's MOV demuxer defaults to rejecting external data
        # references. Pin the options explicitly so a future default change
        # cannot make an uploaded MP4 open another MAIN-PC file.
        input_options = ["-enable_drefs", "0", "-use_absolute_path", "0"]
    _run(
        [
            ffmpeg,
            "-y",
            "-hide_banner",
            "-loglevel",
            "error",
            "-nostdin",
            # Force a demuxer selected from file magic. The input remains a
            # seekable file for non-fast-start MP4/M4A, while a forged
            # playlist cannot select HLS/concat or another nested-input
            # demuxer. Network protocols are not permitted.
            "-protocol_whitelist",
            "file",
            "-f",
            demuxer,
            *input_options,
            "-i",
            str(source.resolve()),
            "-map",
            "0:a:0",
            "-vn",
            *(["-af", audio_filter] if audio_filter else []),
            "-ac",
            "1",
            "-ar",
            str(SAMPLE_RATE),
            "-c:a",
            "pcm_s16le",
            "-t",
            str(max_audio_seconds + 1),
            str(target),
        ],
        timeout=timeout,
    )


def detect_demuxer(source: Path) -> str:
    try:
        with source.open("rb") as stream:
            header = stream.read(64)
    except OSError as exc:
        raise CandidateRejected(f"media input is unreadable: {exc}") from exc
    if len(header) >= 12 and header[:4] in {b"RIFF", b"RF64", b"BW64"} and header[8:12] == b"WAVE":
        return "wav"
    if header.startswith(b"fLaC"):
        return "flac"
    if header.startswith(b"OggS"):
        return "ogg"
    if header.startswith(b"\x1a\x45\xdf\xa3"):
        return "matroska"
    if len(header) >= 12 and header[4:8] == b"ftyp":
        return "mov"
    if header.startswith(b"ID3"):
        return "mp3"
    if len(header) >= 2 and header[0] == 0xFF:
        if header[1] & 0xF6 == 0xF0:
            return "aac"
        if header[1] & 0xE0 == 0xE0:
            return "mp3"
    raise CandidateRejected("unsupported or unrecognized media container")


def enforce_audio_limit(total_samples: int, max_audio_seconds: int) -> float:
    duration_seconds = total_samples / SAMPLE_RATE
    if duration_seconds > max_audio_seconds:
        raise CandidateRejected(
            f"decoded audio exceeds the {max_audio_seconds}-second service limit"
        )
    return duration_seconds


def ensure_before_deadline(deadline: float | None) -> None:
    if deadline is not None and time.monotonic() >= deadline:
        raise CandidateRejected("inference deadline exceeded")


def remaining_timeout(deadline: float | None, *, maximum: float = 600) -> float:
    if deadline is None:
        return maximum
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise CandidateRejected("inference deadline exceeded")
    return min(maximum, remaining)


def pcm_frame_count(path: Path) -> int:
    try:
        with wave.open(str(path), "rb") as stream:
            if (
                stream.getnchannels() != 1
                or stream.getframerate() != SAMPLE_RATE
                or stream.getsampwidth() != SAMPLE_WIDTH_BYTES
            ):
                raise CandidateRejected("canonical PCM format is unsafe")
            frames = stream.getnframes()
    except (OSError, wave.Error) as exc:
        raise CandidateRejected("canonical PCM is unreadable") from exc
    if frames <= 0:
        raise CandidateRejected("canonical PCM is empty")
    return frames


def silence_spans(
    path: Path,
    *,
    total_samples: int,
    ffmpeg: str,
    timeout: float = 600,
) -> list[Silence]:
    result = _run(
        [
            ffmpeg,
            "-hide_banner",
            "-nostdin",
            "-i",
            str(path),
            "-af",
            f"silencedetect=noise={SILENCE_NOISE_DB}dB:d={SILENCE_DURATION_SECONDS}",
            "-f",
            "null",
            "-",
        ],
        timeout=timeout,
    )
    start_re = re.compile(r"silence_start:\s*([0-9.]+)")
    end_re = re.compile(r"silence_end:\s*([0-9.]+)")
    active_start: float | None = None
    spans: list[Silence] = []
    for line in result.stderr.splitlines():
        if match := start_re.search(line):
            active_start = float(match.group(1))
            continue
        match = end_re.search(line)
        if match is None or active_start is None:
            continue
        end = float(match.group(1))
        start_sample = max(0, min(total_samples, round(active_start * SAMPLE_RATE)))
        end_sample = max(0, min(total_samples, round(end * SAMPLE_RATE)))
        if end_sample > start_sample:
            spans.append(Silence(start_sample, end_sample))
        active_start = None
    if active_start is not None:
        start_sample = max(0, min(total_samples, round(active_start * SAMPLE_RATE)))
        if total_samples > start_sample:
            spans.append(Silence(start_sample, total_samples))
    minimum = round(SILENCE_DURATION_SECONDS * SAMPLE_RATE)
    return [span for span in spans if span.duration_samples >= minimum]


def fixed_windows(total_samples: int) -> list[CoreWindow]:
    """Split dense long-form audio into balanced, model-safe fixed windows."""

    # Divide rather than repeatedly cutting at a fixed point: this prevents a
    # tiny final tail while retaining a strict, bounded input duration for every
    # GigaAM invocation.  This is the safe fallback when speech has no detected
    # silence, not a quality-only rejection condition.
    count = (total_samples + TARGET_CORE_SAMPLES - 1) // TARGET_CORE_SAMPLES
    cuts = [round(index * total_samples / count) for index in range(count + 1)]
    return [
        CoreWindow(index, start, end)
        for index, (start, end) in enumerate(zip(cuts, cuts[1:]))
    ]


def choose_cores_with_strategy(
    total_samples: int, silences: Iterable[Silence]
) -> tuple[list[CoreWindow], str]:
    """Prefer silence cuts, falling back to balanced fixed-size windows."""

    if total_samples <= 0:
        raise CandidateRejected("invalid source duration")
    # The smaller core limit is a planning target for multi-window audio;
    # short clips remain safe until the model's actual input limit.
    if total_samples <= MAX_MODEL_SAMPLES:
        return [CoreWindow(0, 0, total_samples)], "single_window"
    silence_spans = [
        span
        for span in silences
        if span.duration_samples >= round(SILENCE_DURATION_SECONDS * SAMPLE_RATE)
    ]

    def viable_cuts(start: int) -> list[int]:
        lower, upper = start + MIN_CORE_SAMPLES, start + MAX_CORE_SAMPLES
        target = start + TARGET_CORE_SAMPLES
        cuts: set[int] = set()
        for span in silence_spans:
            lo = max(span.start_sample, lower)
            hi = min(span.end_sample, upper)
            if lo > hi:
                continue
            cuts.add(lo)
            cuts.add(hi)
            if lo <= target <= hi:
                cuts.add(target)
        return sorted(cuts, key=lambda cut: (abs(cut - target), -cut))

    @lru_cache(maxsize=None)
    def path_from(start: int) -> tuple[int, ...] | None:
        remaining = total_samples - start
        if MIN_CORE_SAMPLES <= remaining <= MAX_CORE_SAMPLES:
            return ()
        if remaining < MIN_CORE_SAMPLES:
            return None
        for cut in viable_cuts(start):
            tail = path_from(cut)
            if tail is not None:
                return (cut, *tail)
        return None

    middle = path_from(0)
    if middle is None:
        windows = fixed_windows(total_samples)
        strategy = "fixed_duration_fallback"
    else:
        cuts = [0, *middle, total_samples]
        windows = [CoreWindow(index, start, end) for index, (start, end) in enumerate(zip(cuts, cuts[1:]))]
        strategy = "silence_preferred"
    if not windows or windows[0].start_sample != 0 or windows[-1].end_sample != total_samples:
        raise CandidateRejected("window plan leaves a source gap")
    for left, right in zip(windows, windows[1:]):
        if left.end_sample != right.start_sample:
            raise CandidateRejected("window plan overlaps or leaves a source gap")
    if any(window.duration_samples <= 0 or window.duration_samples > MAX_CORE_SAMPLES for window in windows):
        raise CandidateRejected("window plan violates the duration contract")
    if any(window.duration_samples > MAX_MODEL_SAMPLES for window in windows):
        raise CandidateRejected("window exceeds GigaAM's short-form limit")
    return windows, strategy


def choose_cores(total_samples: int, silences: Iterable[Silence]) -> list[CoreWindow]:
    """Create gap-free, non-overlapping windows within GigaAM's 25 s limit."""

    return choose_cores_with_strategy(total_samples, silences)[0]


def extract_window(source: Path, target: Path, window: CoreWindow) -> None:
    try:
        with wave.open(str(source), "rb") as input_stream:
            input_stream.setpos(window.start_sample)
            frames = input_stream.readframes(window.duration_samples)
            params = input_stream.getparams()
        if len(frames) != window.duration_samples * SAMPLE_WIDTH_BYTES:
            raise CandidateRejected("canonical PCM window is truncated")
        with wave.open(str(target), "wb") as output_stream:
            output_stream.setparams(params)
            output_stream.writeframes(frames)
    except (OSError, wave.Error) as exc:
        raise CandidateRejected("could not create a canonical PCM window") from exc


def tokens(text: str) -> list[str]:
    return WORD_RE.findall(text.casefold())


def repetition_loop(text: str) -> bool:
    words = tokens(text)
    if len(words) < 48:
        return False
    for width in range(1, len(words) // 6 + 1):
        matching_span = 0
        required_span = max(width * 5, 48 - width)
        for index in range(width, len(words)):
            if words[index] == words[index - width]:
                matching_span += 1
            else:
                matching_span = 0
            if matching_span >= required_span:
                return True
    return False


def clean_result(result: Any) -> str:
    # gigaam-v3-e2e-rnnt returns the transcript directly, while some model
    # adapters return an object with a ``text`` attribute.  Keep accepting the
    # latter without rejecting the native GigaAM success value.
    text = result if isinstance(result, str) else getattr(result, "text", None)
    if not isinstance(text, str):
        raise CandidateRejected("model returned missing text")
    clean = " ".join(text.split()).strip()
    if not clean or not tokens(clean):
        return ""
    if repetition_loop(clean):
        raise CandidateRejected("model returned a repetition loop")
    return clean


class GigaAMEngine:
    """One lazily loaded model shared by sequential HTTP jobs."""

    model_id = MODEL_ID
    supports_recording_v2 = False
    supports_language_override = False
    supported_languages = frozenset({"ru"})

    def __init__(self, cache_dir: Path, *, ffmpeg: str = "ffmpeg.exe"):
        self.cache_dir = Path(cache_dir)
        self.ffmpeg = ffmpeg
        self._model: Any = None
        self._torch: Any = None

    @property
    def model_loaded(self) -> bool:
        return self._model is not None

    def unload_model(self) -> bool:
        """Release the model and CUDA cache after the worker has become idle.

        The caller must hold the worker job lock; requests never unload their
        own model while a long-form transcription is still using it.
        """
        if self._model is None:
            return False
        self._model = None
        gc.collect()
        if self._torch is not None:
            self._torch.cuda.empty_cache()
        return True

    def _ensure_model(self) -> None:
        if self._model is not None:
            return
        try:
            import gigaam
            import torch
        except ImportError as exc:
            raise CandidateRejected(f"GigaAM runtime is incomplete: {exc}") from exc
        if not torch.cuda.is_available():
            raise CandidateRejected("CUDA is unavailable")
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        self._model = gigaam.load_model(
            MODEL_NAME,
            device="cuda",
            fp16_encoder=True,
            use_flash=False,
            download_root=str(self.cache_dir),
        )
        self._torch = torch

    def _reset_memory_peak(self) -> None:
        self._torch.cuda.reset_peak_memory_stats(self._torch.cuda.current_device())

    def _memory_peak(self) -> int:
        return int(self._torch.cuda.max_memory_allocated(self._torch.cuda.current_device()))

    def transcribe(
        self,
        source: Path,
        work_dir: Path,
        *,
        max_audio_seconds: int = 7200,
        deadline: float | None = None,
        observer: Callable[[str, dict[str, Any]], None] | None = None,
        language: str | None = None,
        recording_v2: bool = False,
    ) -> dict[str, Any]:
        """Transcribe one upload and optionally report metadata-only trace events."""

        if recording_v2 or language not in (None, "ru"):
            raise CandidateRejected("unsupported option")

        def emit(event: str, **fields: Any) -> None:
            if observer is not None:
                observer(event, fields)

        source = Path(source)
        work_dir = Path(work_dir)
        if not source.is_file():
            raise CandidateRejected("uploaded audio is absent")
        work_dir.mkdir(parents=True, exist_ok=True)
        started = time.monotonic()
        ensure_before_deadline(deadline)
        canonical = work_dir / "source-16k-mono.wav"
        canonicalize(
            source,
            canonical,
            self.ffmpeg,
            max_audio_seconds=max_audio_seconds,
            timeout=remaining_timeout(deadline),
        )
        ensure_before_deadline(deadline)
        total_samples = pcm_frame_count(canonical)
        enforce_audio_limit(total_samples, max_audio_seconds)
        emit("audio_probed", duration_seconds=round(total_samples / SAMPLE_RATE, 3))
        windows, planning_strategy = choose_cores_with_strategy(
            total_samples,
            silence_spans(
                canonical,
                total_samples=total_samples,
                ffmpeg=self.ffmpeg,
                timeout=remaining_timeout(deadline),
            ),
        )
        emit(
            "chunk_plan",
            decision="accepted",
            planning_strategy=planning_strategy,
            chunk_count=len(windows),
            chunks=[
                {
                    "index": window.index,
                    "start_seconds": round(window.start_sample / SAMPLE_RATE, 3),
                    "end_seconds": round(window.end_sample / SAMPLE_RATE, 3),
                    "duration_seconds": round(window.duration_samples / SAMPLE_RATE, 3),
                }
                for window in windows
            ],
        )
        ensure_before_deadline(deadline)
        self._ensure_model()
        self._reset_memory_peak()
        lines: list[str] = []
        segments: list[dict[str, Any]] = []
        for window in windows:
            ensure_before_deadline(deadline)
            wav = work_dir / f"{window.index:05d}.wav"
            chunk_started = time.monotonic()
            emit(
                "chunk_started",
                chunk_index=window.index,
                start_seconds=round(window.start_sample / SAMPLE_RATE, 3),
                end_seconds=round(window.end_sample / SAMPLE_RATE, 3),
            )
            extract_window(canonical, wav, window)
            text = clean_result(self._model.transcribe(str(wav)))
            ensure_before_deadline(deadline)
            emit(
                "chunk_completed",
                chunk_index=window.index,
                elapsed_seconds=round(time.monotonic() - chunk_started, 3),
                has_text=bool(text),
            )
            if text:
                lines.append(text)
            segments.append(
                {
                    "start": round(window.start_sample / SAMPLE_RATE, 3),
                    "end": round(window.end_sample / SAMPLE_RATE, 3),
                    "text": text,
                }
            )
        transcript = " ".join(lines).strip()
        if not transcript or not tokens(transcript):
            raise CandidateRejected("empty transcription")
        if repetition_loop(transcript):
            raise CandidateRejected("whole-file repetition loop")
        if tokens(transcript) != tokens(" ".join(segment["text"] for segment in segments)):
            raise CandidateRejected("segments do not reconcile with the transcript")
        return {
            "model": MODEL_ID,
            "text": transcript,
            "segments": segments,
            "runtime_seconds": round(time.monotonic() - started, 3),
            "gpu_memory_peak_bytes": self._memory_peak(),
        }
