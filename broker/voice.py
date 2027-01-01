"""Bounded, server-configured voice transports; no caller-selected endpoints."""
import base64
import binascii
import io
import json
import os
import socket
import re
import urllib.parse
import urllib.request
import urllib.error
import wave
from contextlib import nullcontext
from . import voice_gpu
from . import voice_cpu, voice_contour
from . import diarization_contract as diarization
import hashlib

# Two hours of 16 kHz mono PCM. Only memory limits it: base64 JSON is parsed whole.
MAX_AUDIO_BYTES = 256 * 1024 * 1024
MAX_RESULT_BYTES = 32 * 1024 * 1024
# Supported faster-whisper tokenizer codes (not a claim of per-model capability).
# Reject invalid codes before GPU custody/upload; Windows also validates them.
WHISPER_LANGUAGES = frozenset('af am ar as az ba be bg bn bo br bs ca cs cy da de el en es et eu fa fi fo fr gl gu ha haw he hi hr ht hu hy id is it ja jw ka kk km kn ko la lb ln lo lt lv mg mi mk ml mn mr ms mt my ne nl nn no oc pa pl ps pt ro ru sa sd si sk sl sn so sq sr su sv sw ta te tg th tk tl tr tt uk ur uz vi yi yo zh yue'.split())

# Fixed server-owned lanes: no caller endpoints or sibling fallback.
# Require reported model identity, not merely a configured port label.
_HTTP_WORKERS = {
    diarization.PROFILE: ('DIARIZATION', '', diarization.MODEL),
    'voice-gigaam-v1': ('GIGAAM', '', 'gigaam-v3-e2e-rnnt'),
    'voice-whisper-gpu-v1': ('WHISPER_GPU', '', 'whisper-medium-int8-mainpc-cuda'),
    'voice-whisper-gpu-large-v3-v1': ('WHISPER_LARGE', '', 'whisper-large-v3-mainpc-cuda'),
}

# The same jobs on the broker's own machine. Its models stay loaded.
_LAPTOP_WORKERS = {
    'voice-gigaam-v1': ('LAPTOP_GIGAAM', 'gigaam-v3-e2e-rnnt'),
    'voice-whisper-gpu-v1': ('LAPTOP_WHISPER', 'whisper-medium-q8-laptop-vulkan'),
}


def validate(payload, profile):
    if profile == voice_contour.PROFILE:
        payload = voice_contour.validate(payload)
        validate({k:payload[k] for k in ("audio_base64","filename")}, 'voice-gigaam-v1')
        return payload
    allowed = ({"audio_base64", "filename", "diarization"} if profile == diarization.PROFILE
               else {"audio_base64", "filename", "response_format"} if profile == voice_cpu.PROFILE
               else {"audio_base64", "filename", "language"})
    if not isinstance(payload, dict) or set(payload) - allowed:
        raise ValueError("voice payload requires only audio_base64 and filename")
    encoded, filename = payload.get("audio_base64"), payload.get("filename")
    limit = voice_cpu.MAX_AUDIO if profile == voice_cpu.PROFILE else MAX_AUDIO_BYTES
    if not isinstance(encoded, str) or len(encoded) > ((limit + 2) // 3) * 4:
        raise ValueError("voice audio exceeds limit or is not base64")
    try:
        audio = base64.b64decode(encoded, validate=True)
    except (ValueError, binascii.Error):
        raise ValueError("invalid audio base64") from None
    if not audio or len(audio) > limit:
        raise ValueError(f"voice audio must be nonempty and at most {limit} bytes")
    if not isinstance(filename, str) or not filename or len(filename) > 128 or any(c not in 'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-' for c in filename):
        raise ValueError("invalid filename")
    if profile == diarization.PROFILE:
        if (payload.get("diarization") != diarization.OPTIONS or filename != 'audio.flac'
                or not audio.startswith(b'fLaC')):
            raise ValueError("diarization requires pinned options and whole-input FLAC")
        return {"audio_base64": encoded, "filename": filename, "diarization": dict(diarization.OPTIONS)}
    if profile == voice_cpu.PROFILE:
        voice_cpu.configuration()
        if payload.get("response_format") != "segments-v1" or filename != "audio.flac" or not audio.startswith(b'fLaC'):
            raise ValueError("CPU voice requires FLAC and segments-v1")
        return {"audio_base64": encoded, "filename": filename, "response_format": "segments-v1"}
    if profile == "voice-wyoming-v1":
        try:
            with wave.open(io.BytesIO(audio), 'rb') as wav:
                if (wav.getnchannels(), wav.getsampwidth(), wav.getframerate(), wav.getcomptype()) != (1, 2, 16000, 'NONE'):
                    raise ValueError("Wyoming requires 16 kHz mono PCM16 WAV")
        except (wave.Error, EOFError):
            raise ValueError("Wyoming requires 16 kHz mono PCM16 WAV") from None
    result = {"audio_base64": encoded, "filename": filename}
    if "language" in payload:
        language=payload["language"]
        if not isinstance(language,str) or not re.fullmatch(r'[a-z]{2,3}',language):
            raise ValueError('invalid explicit language')
        if profile=='voice-gigaam-v1' and language!='ru':raise ValueError('GigaAM language unsupported')
        if profile in ('voice-whisper-gpu-v1','voice-whisper-gpu-large-v3-v1') and language not in WHISPER_LANGUAGES:
            raise ValueError('unsupported Whisper language')
        result['language']=language
    return result


def audio_seconds(payload):
    """Length of the recording; for unknown formats a guess that is rather too long."""
    audio = base64.b64decode(payload['audio_base64'])
    try:
        if audio.startswith(b'RIFF'):
            with wave.open(io.BytesIO(audio), 'rb') as stream:
                return stream.getnframes() / stream.getframerate()
        if audio.startswith(b'fLaC'):
            info = int.from_bytes(audio[18:26], 'big')  # 20 bits rate, 8 bits format, 36 bits length
            if info & (1 << 36) - 1:
                return (info & (1 << 36) - 1) / (info >> 44)
        if audio.startswith(b'OggS') and b'OpusHead' in audio[:64]:
            page = audio.rindex(b'OggS')
            return int.from_bytes(audio[page + 6:page + 14], 'little') / 48000
    except (wave.Error, EOFError, ValueError, ZeroDivisionError):
        pass
    return len(audio) / 2000  # 16 kbit/s


def safe_error_summary(error):
    # Never store raw backend response/exception text in a transcript receipt.
    if isinstance(error, (voice_contour.BackendRejected, voice_contour.LocalContourExhausted)):
        return 'ASR execution failed (' + type(error).__name__ + ': ' + error.safe_code + ')'
    return 'ASR execution failed (' + type(error).__name__ + ')'


def open_worker(profile, request, timeout):
    if profile != diarization.PROFILE:
        return urllib.request.urlopen(request, timeout=timeout)
    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, req, fp, code, msg, headers, newurl):
            return None
    return urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect()).open(request, timeout=timeout)


def laptop_worker(profile):
    """(url, token, model) of the laptop worker for this profile, or None."""
    if profile not in _LAPTOP_WORKERS:
        return None
    prefix, model = _LAPTOP_WORKERS[profile]
    url = os.environ.get('BROKER_' + prefix + '_URL', '').rstrip('/')
    token = os.environ.get('BROKER_' + prefix + '_TOKEN', '')
    return (url, token, model) if url and token else None


def laptop_status(profile):
    url, token, model = laptop_worker(profile)
    request = urllib.request.Request(url + '/v1/status', headers={'Authorization': 'Bearer ' + token})
    with urllib.request.urlopen(request, timeout=3) as response:
        status = json.loads(response.read(65536))
    if status.get('model') != model or status.get('status') != 'ready':
        raise RuntimeError('laptop voice worker is not ready')
    return status


def execute_laptop(profile, payload, timeout):
    validate(payload, profile)
    worker = laptop_worker(profile)
    if worker is None:
        raise voice_contour.BackendUnconfigured('laptop voice worker is not configured')
    url, token, model = worker
    query = ''
    if payload.get('language') and profile != 'voice-gigaam-v1':
        query = '?' + urllib.parse.urlencode({'language': payload['language']})
    request = urllib.request.Request(
        url + '/v1/transcribe' + query, data=base64.b64decode(payload['audio_base64']), method='POST',
        headers={'Authorization': 'Bearer ' + token, 'Content-Type': 'application/octet-stream',
                 'Accept': 'application/json', 'X-Filename': payload['filename']})
    return _checked_text(_send(profile, request, timeout), model)


def execute(profile, payload, timeout):
    validate(payload, profile)
    if profile==voice_contour.PROFILE:
        def windows(model_profile, audio_payload, remaining):
            return execute(model_profile, audio_payload, remaining)
        def laptop(model_profile, audio_payload, remaining):
            return execute_laptop(model_profile, audio_payload, remaining)
        return voice_contour.execute(payload,timeout,windows,laptop)
    audio = base64.b64decode(payload['audio_base64'])
    if profile == 'voice-wyoming-v1':
        return _wyoming(audio, timeout)
    if profile not in _HTTP_WORKERS:
        raise RuntimeError('unknown voice profile')
    prefix, query, required_model = _HTTP_WORKERS[profile]
    url = os.environ.get('BROKER_' + prefix + '_URL', '').rstrip('/')
    token = os.environ.get('BROKER_' + prefix + '_TOKEN', '')
    if not url or not token:
        raise voice_contour.BackendUnconfigured(prefix + ' worker URL/token not configured')
    if payload.get('language') and prefix!='GIGAAM':
        status_request=urllib.request.Request(url+'/v1/status',headers={'Authorization':'Bearer '+token})
        with urllib.request.urlopen(status_request,timeout=min(5,timeout)) as response:
            status_raw=response.read(65537)
            if len(status_raw)>65536:raise voice_contour.BackendRejected('worker status too large')
            status=json.loads(status_raw)
        if not isinstance(status,dict) or status.get('language_override') is not True:
            raise voice_contour.BackendRejected('worker does not support explicit language')
        query='?'+urllib.parse.urlencode({'language':payload['language']})
    guard = voice_gpu.CURRENT.get()
    if profile == diarization.PROFILE and guard is None:
        raise RuntimeError('diarization requires the durable queue GPU guard')
    with guard.claim(profile,timeout) if guard else nullcontext(None) as claim:
        request = urllib.request.Request(url + '/v1/transcribe' + query, data=audio, method='POST', headers={
            'Authorization': 'Bearer ' + token, 'Content-Type': 'application/octet-stream',
            'Accept': 'application/json', 'X-Filename': payload['filename'],
            **({'X-Request-Id':claim.request_id} if claim else {}),
            **({'X-Previous-Request-Id':claim.previous_id} if claim and claim.previous_id else {}),
        })
        transport_timeout=claim.remaining() if claim else timeout
        if claim:claim.upload_started=True
        if guard:guard.worker_calls+=1
        with guard.span('worker_http') if guard else nullcontext():
            result = _send(profile, request, transport_timeout)
    if profile == diarization.PROFILE:
        return diarization.validate_result(result, hashlib.sha256(audio).hexdigest())
    return _checked_text(result, required_model)


def _send(profile, request, timeout):
    try:
        with open_worker(profile, request, timeout) as response:
            raw = response.read(MAX_RESULT_BYTES + 1)
            if len(raw) > MAX_RESULT_BYTES:
                raise voice_contour.BackendRejected('voice worker response exceeds bound')
            return json.loads(raw)
    except urllib.error.HTTPError as exc:
        # Preserve only worker-owned enumerated diagnostics, not raw response
        # text, credentials, transcript content or arbitrary exception details.
        code = 'backend_rejected'
        try:
            raw = exc.read(4097)
            data = json.loads(raw) if len(raw) <= 4096 else None
            if isinstance(data,dict):
                for field in ('detail','error'):
                    candidate = data.get(field)
                    if isinstance(candidate,str) and candidate in voice_contour.SAFE_WORKER_CODES:
                        code = candidate
                        break
        except (OSError,ValueError):
            pass
        finally:
            exc.close()
        raise voice_contour.BackendRejected(code) from None


def _checked_text(result, required_model):
    if not isinstance(result, dict) or not isinstance(result.get('text'), str):
        raise voice_contour.BackendRejected('voice worker returned invalid result')
    if required_model is not None and result.get('model') != required_model:
        raise voice_contour.BackendRejected('voice worker model identity is invalid')
    return result


def _wyoming(audio, timeout):
    host = os.environ.get('BROKER_WYOMING_HOST', '127.0.0.1')
    port = int(os.environ.get('BROKER_WYOMING_PORT', '10300'))
    def send(sock, typ, data=None, payload=b''):
        body = json.dumps(data).encode() if data else b''
        header = {'type': typ}
        if body: header['data_length'] = len(body)
        if payload: header['payload_length'] = len(payload)
        sock.sendall(json.dumps(header).encode() + b'\n' + body + payload)
    with socket.create_connection((host, port), timeout=timeout) as sock, wave.open(io.BytesIO(audio), 'rb') as wav:
        sock.settimeout(timeout)
        send(sock, 'transcribe')
        meta = {'rate': 16000, 'width': 2, 'channels': 1}
        send(sock, 'audio-start', meta)
        while chunk := wav.readframes(16000):
            send(sock, 'audio-chunk', meta, chunk)
        send(sock, 'audio-stop')
        stream = sock.makefile('rb')
        while True:
            line = stream.readline(65537)
            if not line or len(line) > 65536: raise RuntimeError('invalid Wyoming response')
            header = json.loads(line)
            data_len, payload_len = header.get('data_length', 0), header.get('payload_length', 0)
            if not isinstance(data_len, int) or not isinstance(payload_len, int) or min(data_len, payload_len) < 0 or data_len + payload_len > 1048576:
                raise RuntimeError('invalid Wyoming event size')
            body = stream.read(data_len + payload_len)
            if len(body) != data_len + payload_len: raise RuntimeError('truncated Wyoming response')
            data = json.loads(body[:data_len]) if data_len else {}
            if header.get('type') == 'transcript':
                if not isinstance(data.get('text'), str): raise RuntimeError('invalid Wyoming transcript')
                return {'text': data['text']}
            if header.get('type') == 'error': raise RuntimeError('Wyoming worker error')
