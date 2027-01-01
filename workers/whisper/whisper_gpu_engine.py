"""On-demand CUDA Whisper using the verified CPU service decoding settings.

VRAM admission is opportunistic, not an exclusive lease across Ollama/GigaAM.
No model is downloaded, no other process is stopped, and no CPU fallback exists.
"""
from __future__ import annotations
import gc
import hashlib
import math
import logging
import os
from pathlib import Path
import re
import subprocess
import sys
import sysconfig
import time
import wave
from stt_native_word_alignment import aligned_row, finite_real, METHOD as WORD_METHOD, PRECISION as WORD_PRECISION
from recording_native_diagnostics import NumericRejectionSink, numeric

from stt_text_policy import TextPolicy, transcript_has_invalid_unicode
from gigaam_engine import (CandidateRejected, canonicalize, ensure_before_deadline,
                           remaining_timeout, enforce_audio_limit)

def _reject_native_bounds(stage, index, samples, a, b, previous, text_present, *, sink=None, identity=None):
    # Bounded numeric diagnostics only, never speech/path/body/token/exception.
    def number(value):
        return value if type(value) in (int, float) and math.isfinite(value) and abs(value) <= 1000000 else 'invalid_or_large'
    logging.getLogger(__name__).warning(
        'recording_native_bounds stage=%s row=%d samples=%d start_seconds=%s end_seconds=%s previous_start=%d text_present=%s',
        stage, index, samples, number(a), number(b), previous, bool(text_present))
    if sink is not None:
        sink.write(numeric(stage, index, samples, a, b, previous, text_present),
                   identity() if callable(identity) else (identity or {}))
    raise CandidateRejected('recording_native_bounds')


WORD_RE = re.compile(r"(?=[\w-]*[^\W_])[\w-]+")


def repetition_loop(text: str) -> bool:
    words = WORD_RE.findall(text.casefold())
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


MODEL_ID = os.environ.get("WHISPER_MODEL_ID", "whisper-medium-int8-mainpc-cuda").strip() or "whisper-medium-int8-mainpc-cuda"
AUDIO_FILTER = "dynaudnorm=f=200:g=15"
# faster-whisper tokenizer language codes; validate without importing/loading a model.
# https://github.com/SYSTRAN/faster-whisper/blob/v1.2.1/faster_whisper/tokenizer.py
SUPPORTED_LANGUAGES = frozenset("af am ar as az ba be bg bn bo br bs ca cs cy da de el en es et eu fa fi fo fr gl gu ha haw he hi hr ht hu hy id is it ja jw ka kk km kn ko la lb ln lo lt lv mg mi mk ml mn mr ms mt my ne nl nn no oc pa pl ps pt ro ru sa sd si sk sl sn so sq sr su sv sw ta te tg th tk tl tr tt uk ur uz vi yi yo zh yue".split())

def resolve_model_id():
    # Called after --env has been loaded, not when this module is imported.
    return os.environ.get("WHISPER_MODEL_ID", "").strip() or "whisper-medium-int8-mainpc-cuda"


def _configure_windows_cuda_dll_path():
    """Expose this interpreter's NVIDIA wheels to CTranslate2's lazy loader."""
    if sys.platform != "win32":
        return
    site_packages = Path(sysconfig.get_path("purelib"))
    previous = os.environ.get("PATH", "")
    entries = previous.split(os.pathsep)
    # CUDA_DLL_DIR: reuse the libraries of another install instead of a copy.
    additions = [d for d in [os.environ.get("CUDA_DLL_DIR", "").strip()] if d and d not in entries]
    for library in ("cublas", "cudnn"):
        directory = site_packages / "nvidia" / library / "bin"
        if directory.is_dir() and str(directory) not in entries:
            additions.append(str(directory))
    if additions:
        # Only this process (and its children), never the user/machine PATH.
        # Keep it set: CUDA DLLs can load later, during the first encoder call;
        # os.add_dll_directory alone does not cover that native loader path.
        os.environ["PATH"] = os.pathsep.join(additions + ([previous] if previous else []))

def required_free_mib(model_dir):
    """VRAM one model needs, from its weights.

    Measured on an RTX 3060 with int8_float32 and word timestamps: medium
    (1457 MiB file) peaks at 1144 MiB, large-v3 (2944 MiB file) at 2451 MiB.
    """
    return int((Path(model_dir) / "model.bin").stat().st_size / 1048576 * 0.85) + 256


class WhisperGPUEngine:
    supports_recording_v2 = True
    supports_language_override = True
    supported_languages = SUPPORTED_LANGUAGES
    def __init__(self, model_dir: Path, glossary: Path, *, ffmpeg="ffmpeg.exe",
                 min_free_mib=None, device_index=0, prompt_file: Path | None = None, diagnostic_dir=None):
        self.numeric_sink = NumericRejectionSink(diagnostic_dir) if diagnostic_dir is not None else None
        self.model_id = resolve_model_id()
        self.model_dir = Path(model_dir)
        self.ffmpeg = ffmpeg
        self.min_free_mib = required_free_mib(self.model_dir) if min_free_mib is None else int(min_free_mib)
        self.device_index = int(device_index)
        if self.min_free_mib < 1 or self.device_index < 0:
            raise ValueError("invalid_gpu_limits")
        self.policy = TextPolicy.from_path(glossary)
        self.initial_prompt = (Path(prompt_file).read_text(encoding="utf-8").strip()
                               if prompt_file is not None else self.policy.faster_whisper_prompt)
        if not self.initial_prompt:
            raise ValueError("whisper_prompt_empty")
        self._model = None
        self._native_revision = None
        self.gpu_release_confirmed = True
        self.unload_failed = False
        self._custom_prompt_tokens = self.policy._tokens(self.initial_prompt) if prompt_file is not None else ()

    def configured_prompt_echo(self, text):
        candidate = self.policy._tokens(text)
        prompt = self._custom_prompt_tokens
        width = min(6, len(prompt))
        if width < 3:
            return False
        signatures = {prompt[i:i+width] for i in range(len(prompt)-width+1)}
        return any(candidate[i:i+width] in signatures for i in range(len(candidate)-width+1))

    @property
    def model_loaded(self):
        return self._model is not None

    def unload_model(self):
        if self._model is None:
            return False
        model = self._model
        try:
            model.model.unload_model()
        except Exception:
            self.unload_failed = True
            raise
        self._model = None
        self._native_revision = None
        self.gpu_release_confirmed = True
        self.unload_failed = False
        del model
        gc.collect()
        return True

    def _admit_gpu(self):
        try:
            result = subprocess.run(
                ["nvidia-smi", "-i", str(self.device_index),
                 "--query-gpu=memory.free", "--format=csv,noheader,nounits"],
                capture_output=True, text=True, check=True, timeout=5,
            )
            free = int(result.stdout.strip())
        except (OSError, ValueError, subprocess.SubprocessError) as exc:
            raise CandidateRejected("gpu_admission_unavailable") from exc
        if free < self.min_free_mib:
            raise CandidateRejected("gpu_memory_busy")

    def _ensure_model(self):
        if self.unload_failed:
            raise CandidateRejected("whisper_worker_release_required")
        if self._model is not None:
            return
        for name in ("model.bin", "config.json", "tokenizer.json"):
            if not (self.model_dir / name).is_file():
                raise CandidateRejected("whisper_model_not_prepared")
        self._admit_gpu()
        _configure_windows_cuda_dll_path()
        import ctranslate2
        from faster_whisper import WhisperModel
        # Match CPU int8 + float32 nonquantized layers; no automatic fp16 change.
        if "int8_float32" not in ctranslate2.get_supported_compute_types("cuda", self.device_index):
            raise CandidateRejected("cuda_int8_float32_unavailable")
        self.gpu_release_confirmed = False
        self._model = WhisperModel(
            str(self.model_dir), device="cuda", device_index=self.device_index,
            compute_type="int8_float32", cpu_threads=6, num_workers=1,
            local_files_only=True,
        )
        prompt_tokens = len(self._model.hf_tokenizer.encode(" " + self.initial_prompt, add_special_tokens=False).ids)
        if prompt_tokens > 223:
            raise CandidateRejected("whisper_prompt_too_long")

    def check_cuda(self):
        """Exercise real encoder/decoder kernels, bypassing VAD on synthetic silence."""
        import numpy as np
        try:
            self._ensure_model()
            segments, _ = self._model.transcribe(np.zeros(16000, dtype=np.float32),
                                                language=None, beam_size=3, vad_filter=False)
            for _segment in segments:
                pass
        finally:
            self.unload_model()

    def transcribe(self, source, work_dir, *, max_audio_seconds, deadline=None, observer=None, language=None, recording_v2=False):
        if language is not None and language not in self.supported_languages:
            raise CandidateRejected("unsupported_language")
        started = time.monotonic()
        completed = False
        try:
            ensure_before_deadline(deadline)
            if recording_v2:
                # Reserved ingress: canonical lossless PCM, never arbitrary media.
                with wave.open(str(source), 'rb') as wav:
                    if (wav.getnchannels(), wav.getsampwidth(), wav.getframerate(), wav.getcomptype()) != (1, 2, 16000, 'NONE'):
                        raise CandidateRejected('recording_pcm_required')
                    input_samples = wav.getnframes()
                if not 0 < input_samples <= max_audio_seconds * 16000:
                    raise CandidateRejected('recording_part_bound')
                input_sha = hashlib.sha256(Path(source).read_bytes()).hexdigest()
            Path(work_dir).mkdir(parents=True, exist_ok=True)
            target = Path(work_dir) / "whisper-normalized.wav"
            canonicalize(Path(source), target, self.ffmpeg,
                         max_audio_seconds=max_audio_seconds,
                         timeout=remaining_timeout(deadline), audio_filter=AUDIO_FILTER)
            import numpy as np
            with wave.open(str(target), "rb") as stream:
                duration = enforce_audio_limit(stream.getnframes(), max_audio_seconds)
                samples = np.frombuffer(stream.readframes(stream.getnframes()), dtype="<i2").astype(np.float32) / 32768.0
            if recording_v2 and len(samples) != input_samples:
                raise CandidateRejected('recording_decode_sample_mismatch')
            ensure_before_deadline(deadline)
            self._ensure_model()
            ensure_before_deadline(deadline)
            chunks, _info = self._model.transcribe(
                samples, language=language, beam_size=3, vad_filter=True,
                vad_parameters={"threshold": 0.35, "min_speech_duration_ms": 250,
                                "min_silence_duration_ms": 2000},
                initial_prompt=self.initial_prompt,
                **({"word_timestamps": True} if recording_v2 else {}),
            )
            segments = []
            alignment_words = []
            for chunk in chunks:
                ensure_before_deadline(deadline)
                raw_start, raw_end = chunk.start, chunk.end
                if recording_v2:
                    try:raw_start,raw_end=finite_real(raw_start),finite_real(raw_end)
                    except ValueError:
                        _reject_native_bounds('seconds_invalid',len(segments),input_samples,
                            chunk.start,chunk.end,-1,bool(chunk.text))
                segments.append({"start": raw_start, "end": raw_end, "text": chunk.text.strip()})
                if recording_v2:
                    alignment_words.append([dict(start=w.start,end=w.end,word=w.word)
                        for w in (getattr(chunk,'words',None) or [])])
            text = " ".join(part["text"] for part in segments).strip()
            if not text and not recording_v2:
                raise CandidateRejected("empty_transcript")
            if transcript_has_invalid_unicode(text) or repetition_loop(text):
                raise CandidateRejected("invalid_transcript")
            if self.policy.prompt_echo_reason(text) or self.configured_prompt_echo(text):
                raise CandidateRejected("prompt_echo")
            result = {"model": self.model_id, "device": "cuda", "compute_type": "int8_float32",
                    "text": text, "segments": segments, "duration_seconds": duration,
                    "runtime_seconds": round(time.monotonic() - started, 3),
                    "settings": {"language": language, "detected_language": getattr(_info, "language", None), "beam_size": 3, "vad_threshold": 0.35,
                                 "audio_filter": AUDIO_FILTER,
                                 "prompt_sha256": hashlib.sha256(self.initial_prompt.encode()).hexdigest()}}
            if recording_v2:
                def identity():
                    # Best-effort metadata only on rejection; never make a valid
                    # transcript depend on reading diagnostic source/config files.
                    def file_sha(path):
                        try:
                            return hashlib.sha256(path.read_bytes()).hexdigest()
                        except OSError:
                            return None
                    return dict(input_sha256=input_sha,
                        engine_sha256=file_sha(Path(__file__)),
                        prompt_sha256=hashlib.sha256(self.initial_prompt.encode()).hexdigest(),
                        model_config_sha256=file_sha(self.model_dir / 'config.json'))
                native_rows, word_evidence, previous = [], [], -1
                for index, row in enumerate(segments):
                    try:
                        native_row, spans = aligned_row(row['text'],alignment_words[index],input_samples,previous)
                    except ValueError:
                        _reject_native_bounds('sample_grid_or_empty',index,input_samples,
                            row['start'],row['end'],previous,bool(row['text']),sink=self.numeric_sink,identity=identity)
                    previous = native_row['start_sample']
                    native_rows.append(native_row)
                    word_evidence.append(spans)
                # Hash actual weights, not a mutable model alias or CPU receipt.
                if self._native_revision is None:
                    weights = hashlib.sha256()
                    with (self.model_dir / 'model.bin').open('rb') as f:
                        for block in iter(lambda: f.read(1024**2), b''):
                            ensure_before_deadline(deadline)
                            weights.update(block)
                    self._native_revision = 'sha256:' + weights.hexdigest()
                result['native_timing'] = dict(schema='whisper-native-pcm-v2', audio_sha256=input_sha,
                    sample_rate=16000, samples=input_samples, processed_ranges=[[0, input_samples]],
                    backend='faster_whisper', device='cuda', model=self.model_id,
                    revision=self._native_revision, method=WORD_METHOD,
                    precision=WORD_PRECISION, segments=native_rows, word_alignment=word_evidence,
                    speaker_scope='part_local_or_unknown', no_speech=not bool(native_rows))
            completed = True
            return result
        finally:
            # Successful requests keep the model warm for the worker's idle
            # window. Failures unload immediately so an OOM/corrupt model
            # cannot pin the GPU or falsely retain the broker fence.
            if not completed:
                self.unload_model()
