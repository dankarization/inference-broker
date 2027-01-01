"""Safe, asynchronous Ollama-shaped admission contract."""

from __future__ import annotations

import json
import base64
import binascii
from typing import Any

from .profiles import PROFILES
from .qwen_budget import PROFILE as QWEN64_PROFILE


class CompatibilityError(ValueError):
    """The supplied Ollama-shaped request cannot enter broker admission."""


UNCENSORED_EVAL_PROFILES = frozenset({
    "uncensored-eval-rvn-iq2m",
    "uncensored-eval-rvn-iq2s",
    "uncensored-eval-rvn-iq2xs",
    "uncensored-eval-rvn-iq2xxs",
    "uncensored-eval-huihui-q2kxl",
    "uncensored-eval-unleashed-q2kxl",
    "uncensored-eval-hauhau-iq2m",
})


def validate_uncensored_eval_payload(payload: Any) -> dict[str, Any]:
    """Keep comparison jobs text-only and free of speculative draft controls."""
    if not isinstance(payload, dict):
        raise CompatibilityError("uncensored evaluation payload must be a JSON object")
    if payload.get("images") not in (None, []):
        raise CompatibilityError("uncensored evaluation is text-only")
    options = payload.get("options", {})
    if not isinstance(options, dict):
        raise CompatibilityError("uncensored evaluation options must be an object")
    for scope, values in (("payload", payload), ("options", options)):
        prohibited = sorted(
            str(key) for key in values
            if "draft" in str(key).lower() or "mtp" in str(key).lower()
        )
        if prohibited:
            raise CompatibilityError(
                f"uncensored evaluation must not enable MTP/draft parameters in {scope}: "
                + ", ".join(prohibited)
            )
    return dict(payload)


def submit(broker: Any, kind: str, request: Any) -> dict[str, Any]:
    if kind not in {"chat", "generate"}:
        raise CompatibilityError("unsupported compatibility endpoint")
    if not isinstance(request, dict):
        raise CompatibilityError("request must be a JSON object")
    profile = request.get("profile")
    if not isinstance(profile, str) or profile not in PROFILES:
        raise CompatibilityError("a known server-side profile is required")
    if "model" in request and request["model"] != PROFILES[profile].model:
        raise CompatibilityError("caller model must match the selected server-side profile")
    if kind == "generate" and not isinstance(request.get("prompt"), str):
        raise CompatibilityError("generate requires a string prompt")
    if kind == "chat" and not _valid_messages(request.get("messages")):
        raise CompatibilityError("chat requires a non-empty messages array with string role and content")
    if "stream" in request and not isinstance(request["stream"], bool):
        raise CompatibilityError("stream must be boolean")
    source = request.get("source")
    if source is not None and not isinstance(source, str):
        raise CompatibilityError("source must be a string")
    payload = {key: value for key, value in request.items() if key not in {
        "profile", "source", "model", "keep_alive", "stream",
        "source_item_id", "external_id", "priority",
    }}
    try:
        return broker.submit(
            profile, kind, payload, source,
            request.get("source_item_id"), request.get("external_id"),
        )
    except ValueError as exc:
        raise CompatibilityError(str(exc)) from exc


def submit_shutterstock_canary(broker: Any, request: Any) -> dict[str, Any]:
    """Admit the active photo-worker's VLM shape under a distinct canary source."""
    payload = validate_shutterstock_canary_payload(request)
    try:
        return broker.submit(
            "shutterstock-canary", "generate", payload,
            source="shutterstock-canary",
            source_item_id=request.get("source_item_id"),
            external_id=request.get("external_id"),
        )
    except ValueError as exc:
        raise CompatibilityError(str(exc)) from exc


def validate_shutterstock_canary_payload(request: Any) -> dict[str, Any]:
    """Normalize the one bounded VLM payload that may use the canary profile."""
    if not isinstance(request, dict):
        raise CompatibilityError("request must be a JSON object")
    profile = PROFILES["shutterstock-canary"]
    if "model" in request and request["model"] != profile.model:
        raise CompatibilityError("caller model must match the canary profile")
    prompt = request.get("prompt")
    if not isinstance(prompt, str) or not prompt.strip() or len(prompt) > 12_000:
        raise CompatibilityError("prompt must be a non-empty string up to 12000 characters")
    images = request.get("images")
    if not isinstance(images, list) or not 1 <= len(images) <= profile.max_images:
        raise CompatibilityError(f"images must contain 1 to {profile.max_images} base64 images")
    total_bytes = 0
    for image in images:
        if not isinstance(image, str):
            raise CompatibilityError("images must be base64 strings")
        try:
            total_bytes += len(base64.b64decode(image, validate=True))
        except (ValueError, UnicodeEncodeError, binascii.Error):
            raise CompatibilityError("images must be valid base64") from None
    if total_bytes > 8 * 1024 * 1024:
        raise CompatibilityError("decoded images exceed the 8 MiB canary limit")
    schema = request.get("format")
    if not isinstance(schema, dict):
        raise CompatibilityError("format must be a JSON Schema object")
    try:
        schema_bytes = len(json.dumps(schema, separators=(",", ":")).encode())
    except (TypeError, ValueError):
        raise CompatibilityError("format must be JSON serializable") from None
    if schema_bytes > profile.max_schema_bytes:
        raise CompatibilityError("format exceeds the canary schema limit")
    return {
        "prompt": prompt, "images": images, "format": schema,
        "think": "max", "options": {"temperature": 0, "seed": 42},
    }


def validate_shutterstock_video_payload(request: Any) -> dict[str, Any]:
    """Normalize the bounded multimodal payload used by the local video lane.

    Video frames are sampled server-side by the worker into base64 JPEGs; the
    broker accepts at most ``max_images`` frames and a bounded JSON Schema
    (the decision contract), mirroring the canary shape without the canary's
    think/schema strictness.  ``think`` is not forced for the text model.
    """
    if not isinstance(request, dict):
        raise CompatibilityError("request must be a JSON object")
    profile = PROFILES["shutterstock-video"]
    if "model" in request and request["model"] != profile.model:
        raise CompatibilityError("caller model must match the video profile")
    prompt = request.get("prompt")
    if not isinstance(prompt, str) or not prompt.strip() or len(prompt) > 20_000:
        raise CompatibilityError("prompt must be a non-empty string up to 20000 characters")
    images = request.get("images")
    if images is not None:
        # The video lane is multimodal (sampled frames).  When present, frames
        # are validated and bounded; a plain text generate remains supported
        # for compatibility with the earlier server-owned contract.
        if not isinstance(images, list) or not 1 <= len(images) <= profile.max_images:
            raise CompatibilityError(f"images must contain 1 to {profile.max_images} base64 frames")
        total_bytes = 0
        for image in images:
            if not isinstance(image, str):
                raise CompatibilityError("images must be base64 strings")
            try:
                total_bytes += len(base64.b64decode(image, validate=True))
            except (ValueError, UnicodeEncodeError, binascii.Error):
                raise CompatibilityError("images must be valid base64") from None
        if total_bytes > 32 * 1024 * 1024:
            raise CompatibilityError("decoded frames exceed the 32 MiB video limit")
    else:
        images = []
    schema = request.get("format")
    if schema is not None and not isinstance(schema, dict):
        raise CompatibilityError("format must be a JSON Schema object")
    if schema is not None:
        try:
            schema_bytes = len(json.dumps(schema, separators=(",", ":")).encode())
        except (TypeError, ValueError):
            raise CompatibilityError("format must be JSON serializable") from None
        if schema_bytes > profile.max_schema_bytes:
            raise CompatibilityError("format exceeds the video schema limit")
    else:
        schema = {}
    return {
        "prompt": prompt, "images": images, "format": schema,
    }


def submit_shutterstock_video(broker: Any, request: Any) -> dict[str, Any]:
    """Admit one video chunk under the dedicated ``shutterstock-video`` source."""
    payload = validate_shutterstock_video_payload(request)
    try:
        return broker.submit(
            "shutterstock-video", "generate", payload,
            source="shutterstock-video",
            source_item_id=request.get("source_item_id"),
            external_id=request.get("external_id"),
        )
    except ValueError as exc:
        raise CompatibilityError(str(exc)) from exc


OLYA_VISION_PROFILES = {
    "gemma4:12b": ("olya-vision-gemma", False),
    "qwen3-vl:30b": ("olya-vision-qwen", "max"),
    PROFILES["olya-vision-qwen4"].model: ("olya-vision-qwen4", True),
}
# Text contracts that exist for the old and the new model.
OLYA_DECISION_PROFILES = {PROFILES[name].model: name for name in (
    "olya-decision-qwen38", "olya-decision-qwen4")}
SYNCOPIA_MEMORY_PROFILES = {PROFILES[name].model: name for name in (
    "syncopia-memory-qwen38", "syncopia-memory-qwen4")}


def _by_model(profiles: dict[str, str], request: Any, message: str) -> str:
    if not isinstance(request, dict):
        raise CompatibilityError("request must be a JSON object")
    model = request.get("model")
    if not isinstance(model, str) or model not in profiles:
        raise CompatibilityError(message)
    return profiles[model]


def validate_olya_vision_payload(request: Any) -> tuple[str, dict[str, Any]]:
    """Validate Olya's existing photos-only VLM call without accepting overrides."""
    if not isinstance(request, dict):
        raise CompatibilityError("request must be a JSON object")
    model = request.get("model")
    if model not in OLYA_VISION_PROFILES:
        raise CompatibilityError("model must be an approved Olya vision model")
    profile_name, think = OLYA_VISION_PROFILES[model]
    profile = PROFILES[profile_name]
    prompt = request.get("prompt")
    if not isinstance(prompt, str) or not prompt.strip() or len(prompt) > 24_000:
        raise CompatibilityError("prompt must be a non-empty string up to 24000 characters")
    images = request.get("images")
    if not isinstance(images, list) or not 1 <= len(images) <= profile.max_images:
        raise CompatibilityError(
            f"images must contain 1 to {profile.max_images} base64 images"
        )
    total_bytes = 0
    for image in images:
        if not isinstance(image, str):
            raise CompatibilityError("images must be base64 strings")
        try:
            total_bytes += len(base64.b64decode(image, validate=True))
        except (ValueError, UnicodeEncodeError, binascii.Error):
            raise CompatibilityError("images must be valid base64") from None
    if total_bytes > 64 * 1024 * 1024:
        raise CompatibilityError("decoded images exceed the 64 MiB Olya limit")
    schema = request.get("format")
    if not isinstance(schema, dict):
        raise CompatibilityError("format must be a JSON Schema object")
    try:
        schema_bytes = len(json.dumps(schema, separators=(",", ":")).encode())
    except (TypeError, ValueError):
        raise CompatibilityError("format must be JSON serializable") from None
    if schema_bytes > profile.max_schema_bytes:
        raise CompatibilityError("format exceeds the Olya schema limit")
    return profile_name, {
        "prompt": prompt,
        "images": images,
        "format": schema,
        "think": think,
        "options": {
            "temperature": 0,
            "num_ctx": profile.max_context,
            "num_predict": profile.max_output,
        },
    }


def submit_olya_vision(broker: Any, request: Any) -> dict[str, Any]:
    profile_name, payload = validate_olya_vision_payload(request)
    try:
        return broker.submit(
            profile_name,
            "generate",
            payload,
            source="olya-vision",
            source_item_id=request.get("source_item_id"),
            external_id=request.get("external_id"),
        )
    except ValueError as exc:
        raise CompatibilityError(str(exc)) from exc


def validate_olya_decision_payload(request: Any) -> dict[str, Any]:
    """Validate the text-only Olya decision contract."""
    profile = PROFILES[_by_model(OLYA_DECISION_PROFILES, request,
                                 "model must match the Olya decision profile")]
    prompt = request.get("prompt")
    if not isinstance(prompt, str) or not prompt.strip() or len(prompt) > 96_000:
        raise CompatibilityError("prompt must be a non-empty string up to 96000 characters")
    if request.get("images") not in (None, []):
        raise CompatibilityError("Olya decision is text-only")
    schema = request.get("format")
    if not isinstance(schema, dict):
        raise CompatibilityError("format must be a JSON Schema object")
    try:
        schema_bytes = len(json.dumps(schema, separators=(",", ":")).encode())
    except (TypeError, ValueError):
        raise CompatibilityError("format must be JSON serializable") from None
    if schema_bytes > profile.max_schema_bytes:
        raise CompatibilityError("format exceeds the Olya decision schema limit")
    return {
        "prompt": prompt,
        "format": schema,
        "think": "low",
        "options": {
            "temperature": 0,
            "num_ctx": profile.max_context,
            "num_predict": profile.max_output,
        },
    }


def submit_olya_decision(broker: Any, request: Any) -> dict[str, Any]:
    payload = validate_olya_decision_payload(request)
    try:
        return broker.submit(
            OLYA_DECISION_PROFILES[request["model"]],
            "generate",
            payload,
            source="olya-decision",
            source_item_id=request.get("source_item_id"),
            external_id=request.get("external_id"),
        )
    except ValueError as exc:
        raise CompatibilityError(str(exc)) from exc


def validate_syncopia_memory_payload(request: Any) -> dict[str, Any]:
    """Validate schema extraction or explicit low-thinking freeform summaries."""
    profile = PROFILES[_by_model(SYNCOPIA_MEMORY_PROFILES, request,
                                 "model must match the Syncopia memory profile")]
    messages = request.get("messages")
    if not _valid_messages(messages):
        raise CompatibilityError("messages must be a non-empty role/content array")
    if [message["role"] for message in messages] != ["system", "user"]:
        raise CompatibilityError("Syncopia memory requires exactly system then user messages")
    message_bytes = len(json.dumps(messages, ensure_ascii=False, separators=(",", ":")).encode())
    if message_bytes > 196_608:
        raise CompatibilityError("messages exceed the Syncopia memory input limit")
    if request.get("tools") != []:
        raise CompatibilityError("Syncopia memory requires an explicit empty tools array")
    if request.get("stream") is not False:
        raise CompatibilityError("Syncopia memory requires stream=false")
    if request.get("images") not in (None, []):
        raise CompatibilityError("Syncopia memory is text-only")
    payload = {
        "messages": messages,
        "think": False,
        "options": {
            "temperature": 0,
            "num_ctx": profile.max_context,
            "num_predict": profile.max_output,
        },
    }
    if "format" not in request and "response_format" not in request:
        if request.get("think") != "low":
            raise CompatibilityError("Syncopia freeform requires think=low")
        payload["think"] = "low"
        return payload
    response_format = request.get("response_format")
    if response_format not in (None, {"type": "json_object"}):
        raise CompatibilityError("response_format must request one JSON object")
    schema = request.get("format")
    if not isinstance(schema, dict):
        raise CompatibilityError("format must be a JSON Schema object")
    try:
        schema_bytes = len(json.dumps(schema, separators=(",", ":")).encode())
    except (TypeError, ValueError):
        raise CompatibilityError("format must be JSON serializable") from None
    if schema_bytes > profile.max_schema_bytes:
        raise CompatibilityError("format exceeds the Syncopia memory schema limit")
    payload["format"] = schema
    return payload


def submit_syncopia_memory(broker: Any, request: Any) -> dict[str, Any]:
    payload = validate_syncopia_memory_payload(request)
    try:
        return broker.submit(
            SYNCOPIA_MEMORY_PROFILES[request["model"]],
            "chat",
            payload,
            source="syncopia-telegram-memory",
            source_item_id=request.get("source_item_id"),
            external_id=request.get("external_id"),
        )
    except ValueError as exc:
        raise CompatibilityError(str(exc)) from exc


def stream_frames(job: dict[str, Any]) -> list[bytes]:
    """Return persisted job state as NDJSON without polling an executor."""
    model = PROFILES[job["profile"]].model
    frames = [_frame({"model": model, "created_at": job["created"], "done": False,
                      "broker": {"job_id": job["id"], "state": job["state"],
                                 "queue_position": job.get("queue_position")}})]
    if job["state"] == "cancelled":
        frames.append(_frame({"model": model, "done": True, "done_reason": "cancelled"}))
    elif job["state"] == "failed":
        frames.append(_frame({"model": model, "done": True, "error": "broker job failed"}))
    return frames


def _valid_messages(messages: Any) -> bool:
    return isinstance(messages, list) and bool(messages) and all(
        isinstance(message, dict) and isinstance(message.get("role"), str)
        and isinstance(message.get("content"), str) for message in messages
    )


def _frame(value: dict[str, Any]) -> bytes:
    return (json.dumps(value, separators=(",", ":")) + "\n").encode()


GEMMA26_CONTRACT = dict(
    schema="nextcloud-verify-gemma26-v1", model="gemma4:26b",
    model_digest="sha256:001e5dafc3c77684c2307ebc6ab8e336e10c9b18eca52acf547d72fc83c3ca8c",
    quantization="Q4_K_M", think=False,
    options=dict(num_ctx=16384, num_predict=4096, temperature=0),
    keep_alive=300, stream=False,
)
QWEN_EVAL_PROFILES = frozenset({"nextcloud-eval-qwen", QWEN64_PROFILE})
NEXTCLOUD_PROFILES = frozenset({"nextcloud-qwen3-vl", "nextcloud-verify-gemma26"}) | QWEN_EVAL_PROFILES
NEXTCLOUD_SOURCES = frozenset({"nextcloud", "nextcloud-alt10"})


def validate_nextcloud_payload(request, profile_name="nextcloud-qwen3-vl"):
    """Bounded dedicated lane; accepts its own normalized replay shape."""
    if profile_name not in NEXTCLOUD_PROFILES:
        raise CompatibilityError("not a Nextcloud profile")
    profile = PROFILES[profile_name]
    if not isinstance(request, dict) or set(request) - {
        "prompt", "images", "model", "stream", "options", "keep_alive", "think",
    }:
        raise CompatibilityError("unsupported Nextcloud payload fields")
    if request.get("model", profile.model) != profile.model:
        raise CompatibilityError("Nextcloud model must match its dedicated profile")
    prompt, images = request.get("prompt"), request.get("images")
    if not isinstance(prompt, str) or not 1 <= len(prompt.encode()) <= 16_384:
        raise CompatibilityError("Nextcloud prompt must be 1..16384 bytes")
    if not isinstance(images, list) or not 1 <= len(images) <= profile.max_images:
        raise CompatibilityError("Nextcloud requires 1..4 images")
    for value in images:
        if not isinstance(value, str) or not 1 <= len(value) <= 2_800_000:
            raise CompatibilityError("Nextcloud image exceeds byte limit")
        try:
            decoded = base64.b64decode(value, validate=True)
        except (ValueError, binascii.Error) as exc:
            raise CompatibilityError("Nextcloud image must be base64") from exc
        if not decoded or len(decoded) > 2_097_152:
            raise CompatibilityError("Nextcloud image exceeds decoded byte limit")
    if profile_name == "nextcloud-verify-gemma26":
        if request.get("think") is not False:
            raise CompatibilityError("Gemma26 verification requires think=false")
        opts = request.get("options")
        if (not isinstance(opts, dict) or type(opts.get("num_ctx")) is not int
            or type(opts.get("num_predict")) is not int
            or type(opts.get("temperature")) not in (int, float)
            or opts != GEMMA26_CONTRACT["options"]
            or request.get("stream", False) is not False
            or type(request.get("keep_alive", 300)) is not int
            or request.get("keep_alive", 300) != 300):
            raise CompatibilityError("Gemma26 verification settings are server-owned")
        return {"prompt": prompt, "images": images, "stream": False,
                "options": dict(GEMMA26_CONTRACT["options"]), "think": False}
    # Keep the exact v1 normalized payload for old submissions and replays.
    # V2 is explicit thinking with a larger, still server-owned output budget.
    if profile_name in QWEN_EVAL_PROFILES and request.get("think") is not True:
        raise CompatibilityError("Nextcloud evaluation requires think=true")
    if "think" in request and request["think"] is not True:
        raise CompatibilityError("Nextcloud think must be true when supplied")
    options = {"num_ctx": profile.max_context,
               "num_predict": profile.max_output if "think" in request else 2_048,
               "temperature": 0}
    if profile_name in QWEN_EVAL_PROFILES:
        supplied = request.get("options", options)
        if (not isinstance(supplied, dict) or type(supplied.get("num_ctx")) is not int
                or type(supplied.get("num_predict")) is not int
                or type(supplied.get("temperature")) not in (int, float)):
            raise CompatibilityError("Nextcloud evaluation options require exact numeric types")
    if request.get("options", options) != options or request.get("stream", False) is not False:
        raise CompatibilityError("Nextcloud options are server-owned")
    if request.get("keep_alive", profile.keep_alive_seconds) != profile.keep_alive_seconds:
        raise CompatibilityError("Nextcloud keep_alive is server-owned")
    return {"prompt": prompt, "images": images, "stream": False, "options": options,
            **({"think": True} if "think" in request else {})}
