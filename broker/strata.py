"""Strata as one more local backend: Ollama-shaped requests in and out.

Strata serves an OpenAI-compatible API and loads its model on demand. It fills
the whole card, so the broker unloads it before any other GPU work.
"""
from __future__ import annotations

import base64
import json
import re
import threading
import time
import urllib.error
import urllib.request
from dataclasses import replace

from .profiles import PROFILES
from .qwen_budget import PROFILE as QWEN64_PROFILE

EXECUTOR = "strata"
SAMPLING = {"temperature", "top_p", "top_k", "min_p", "seed", "stop",
            "presence_penalty", "frequency_penalty"}
LOAD_SECONDS = 600

# With BROKER_STRATA_NEXTCLOUD=true the Nextcloud image lane runs here, including
# jobs already queued: the request is the same. The archive records which model
# produced each answer, so the evidence below goes with every result.
SERVER_MODEL = "qwen4-35b-a3b-ud-q4_k_m"
NEXTCLOUD_CONTRACT = {
    "schema": "nextcloud-eval-strata-64k-v1", "model": "strata/qwen4-35b-a3b-ud-q4_k_m-tools",
    # sha256 over the sha256 of each GGUF part, one hex digest per line.
    "model_digest": "sha256:401a41f7f93f2152dd0a5b36676db44922f87a94abfb73c3d447934f343ed9cc",
    "quantization": "UD-Q4_K_M", "think": True,
    "options": {"num_ctx": 65536, "num_predict": 16384, "temperature": 0},
    "keep_alive": 300, "stream": False, "request_timeout_seconds": 1800,
    # The model slips foreign words into Russian text and rounds timestamps.
    "system": "Пиши описания только на русском языке, без слов, букв и иероглифов других языков. "
              "Исключение: ключи JSON и текст, который дословно виден на изображении, — его бери в кавычки «». "
              "Числа index и pts копируй из FRAME_MANIFEST точно, не округляя.",
}
EVIDENCE_SCHEMA = "nextcloud-strata-execution-v1"


class StrataError(RuntimeError):
    """Strata refused the request or sent something that is not an answer."""


class StrataBadJSON(StrataError):
    """The model finished, but not with the JSON that the request asked for."""


def _image(data: str) -> dict:
    head = base64.b64decode(data[:24])
    kind = ("png" if head.startswith(b"\x89PNG") else
            "webp" if head[8:12] == b"WEBP" else "jpeg")
    return {"type": "image_url", "image_url": {"url": f"data:image/{kind};base64,{data}"}}


def _messages(messages: list[dict]) -> list[dict]:
    result, open_calls, count = [], [], 0
    for message in messages:
        role, text = message["role"], message.get("content") or ""
        item = {"role": role, "content": text}
        if message.get("images"):
            item["content"] = [*map(_image, message["images"]), {"type": "text", "text": text}]
        if message.get("thinking"):
            item["reasoning_content"] = message["thinking"]
        if message.get("tool_calls"):
            open_calls, item["tool_calls"] = [], []
            for call in message["tool_calls"]:
                count += 1
                function = call["function"]
                call_id = call.get("id") or f"call_{count}"
                open_calls.append((call_id, function["name"]))
                item["tool_calls"].append({"id": call_id, "type": "function", "function": {
                    "name": function["name"],
                    "arguments": json.dumps(function.get("arguments") or {}, ensure_ascii=False)}})
        if role == "tool":
            # Ollama answers calls by id, by name or just in order.
            wanted = message.get("tool_call_id"), message.get("tool_name")
            match = next((c for c in open_calls if c[0] == wanted[0]), None) or next(
                (c for c in open_calls if c[1] == wanted[1]), None) or next(iter(open_calls), None)
            if match is None:
                raise StrataError("tool result without a tool call")
            open_calls.remove(match)
            item["tool_call_id"] = match[0]
        result.append(item)
    return result


def to_openai(kind: str, request: dict) -> dict:
    messages = request.get("messages")
    if kind == "generate":
        messages = [{"role": "user", "content": request["prompt"], "images": request.get("images")}]
        if request.get("system"):
            messages.insert(0, {"role": "system", "content": request["system"]})
    options = request.get("options") or {}
    think = request.get("think") or False
    body = {"model": request["model"], "messages": _messages(messages), "stream": False,
            "max_tokens": options["num_predict"],
            "chat_template_kwargs": {"enable_thinking": bool(think)},
            **{key: value for key, value in options.items() if key in SAMPLING}}
    if isinstance(think, str):
        body["reasoning_effort"] = think
    if request.get("tools"):
        body["tools"] = request["tools"]
    schema = request.get("format")
    if schema == "json":
        body["response_format"] = {"type": "json_object"}
    elif schema:
        body["response_format"] = {"type": "json_schema",
                                   "json_schema": {"name": "output", "schema": schema}}
    return body


def from_openai(kind: str, model: str, answer: dict, seconds: float) -> dict:
    try:
        choice = answer["choices"][0]
        message, reason = choice["message"], choice["finish_reason"]
        text = message.get("content") or ""
        calls = [{"function": {"name": call["function"]["name"],
                               "arguments": json.loads(call["function"]["arguments"] or "{}")}}
                 for call in message.get("tool_calls") or []]
        usage = answer.get("usage") or {}
    except (KeyError, IndexError, TypeError, ValueError) as exc:
        raise StrataError("Strata answer is malformed") from exc
    if reason not in {"stop", "length", "tool_calls"}:
        raise StrataError("Strata answer is incomplete")
    result = {"model": model, "created_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
              "done": True, "done_reason": "length" if reason == "length" else "stop",
              "prompt_eval_count": usage.get("prompt_tokens"),
              "eval_count": usage.get("completion_tokens"),
              "total_duration": int(seconds * 1e9)}
    thinking = message.get("reasoning_content")
    if kind == "generate":
        return {**result, "response": text, **({"thinking": thinking} if thinking else {})}
    result["message"] = {"role": "assistant", "content": text}
    if thinking:
        result["message"]["thinking"] = thinking
    if calls:
        result["message"]["tool_calls"] = calls
    return result


def take_nextcloud() -> None:
    """Point the existing lane at Strata; called once at startup."""
    PROFILES[QWEN64_PROFILE] = replace(
        PROFILES[QWEN64_PROFILE], model=NEXTCLOUD_CONTRACT["model"], executor=EXECUTOR)


def stray_words(text: str, prompt: str) -> list[str]:
    """Words of another language in a Russian description, apart from quotations."""
    plain = re.sub(r"«[^»]*»|\\?\"[a-z_]+\\?\"\s*:", " ", text)
    known = set(re.findall(r"[a-z]+", prompt))
    found = re.findall(r"[\u3040-\u30ff\u3400-\u9fff\uac00-\ud7af]+|(?<![A-Za-z0-9])[a-z]{3,}(?![A-Za-z0-9])", plain)
    return sorted({word for word in found if word not in known})


def window_faults(text: str, prompt: str) -> list[str]:
    """What the archive would refuse in the answer for a window of video frames."""
    manifest = re.search(r"^FRAME_MANIFEST: (\[.*\])\s*$", prompt, re.M)
    if not manifest:
        return []
    try:
        value, wanted = json.loads(text), json.loads(manifest[1])
        frames, limits = value["frames"], value["limitations"]
        faults = []
        if set(value) != {"summary_ru", "frames", "limitations"}:
            faults.append("ключи только summary_ru, frames и limitations")
        if not isinstance(limits, list) or not all(isinstance(item, str) for item in limits):
            faults.append("limitations — список строк, а не одна строка")
        if [(item["index"], item["pts"]) for item in frames] != [
                (item["frame_index"], item["pts"]) for item in wanted]:
            faults.append("index и pts точно как в FRAME_MANIFEST, все кадры по порядку")
        return faults
    except (ValueError, KeyError, TypeError):
        return ["строго один объект JSON с ключами summary_ru, frames и limitations"]


def evidence(status: dict, sampled_at: float) -> dict:
    """What the server said it was running right after the answer."""
    context = status.get("context")
    found = {"schema": EVIDENCE_SCHEMA, "server_model": status.get("model"),
             "engine": status.get("engine"), "loaded": status.get("loaded"),
             "context_length": context.get("native") if isinstance(context, dict) else None,
             "sampled_at": sampled_at}
    if project(found) is None:
        raise StrataError("Strata runs another model or context than the contract")
    return found


def project(value) -> dict | None:
    """The public form of stored evidence; None when any part is off."""
    if (not isinstance(value, dict) or value.get("schema") != EVIDENCE_SCHEMA
            or value.get("server_model") != SERVER_MODEL or value.get("loaded") is not True
            or value.get("context_length") != NEXTCLOUD_CONTRACT["options"]["num_ctx"]
            or not isinstance(value.get("engine"), str) or not 0 < len(value["engine"]) <= 40
            or type(value.get("sampled_at")) not in (int, float) or not 0 < value["sampled_at"] < 1e11):
        return None
    return {**{key: value[key] for key in ("schema", "server_model", "engine", "loaded",
                                           "context_length", "sampled_at")},
            **{key: NEXTCLOUD_CONTRACT[key] for key in ("model", "model_digest", "think")},
            "options": dict(NEXTCLOUD_CONTRACT["options"])}


class StrataHTTP:
    def __init__(self, url: str, token: str):
        self.url, self.token = url.rstrip("/"), token
        self._releasing = threading.Lock()

    def _call(self, path: str, body: dict | None = None, timeout: float = 10) -> dict:
        request = urllib.request.Request(
            self.url + path, None if body is None else json.dumps(body).encode(),
            {"Authorization": "Bearer " + self.token, "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                value = json.loads(response.read())
        except urllib.error.HTTPError as exc:
            with exc:
                try:
                    error = json.loads(exc.read(65_536))["error"]
                except (OSError, ValueError, KeyError, TypeError):
                    error = None
            if isinstance(error, dict) and error.get("code") == "structured_output_failed":
                raise StrataBadJSON(f"Strata: {str(error.get('message'))[:200]}") from None
            raise StrataError(f"Strata answered HTTP {exc.code} to {path}") from None
        if not isinstance(value, dict):
            raise StrataError("Strata answer is malformed")
        return value

    def status(self) -> dict:
        return self._call("/v1/status")

    def loaded(self) -> bool:
        return self._call("/health").get("loaded") is not False

    def release(self) -> None:
        """Give the card back. An unreachable server holds no memory we could free."""
        with self._releasing:  # Strata refuses a second request during the first
            try:
                if not self.loaded():
                    return
            except (urllib.error.URLError, TimeoutError, ConnectionError):
                return
            self._call("/v1/unload", {}, timeout=60)
            if self.loaded():
                raise StrataError("Strata did not release the GPU")

    def run(self, kind: str, request: dict, timeout: float) -> dict:
        started, body = time.monotonic(), to_openai(kind, request)
        try:
            answer = self._call("/v1/chat/completions", body, timeout)
        except StrataBadJSON as error:
            # The server checks JSON only after the answer. Say what was wrong, once.
            left = timeout - (time.monotonic() - started)
            if left < 60:
                raise
            note = (f"Your previous answer was rejected ({error}). Return one valid JSON object: "
                    "escape quotes and line breaks inside strings, no text around the object.")
            messages = body["messages"]
            if messages[0]["role"] == "system":
                messages[0] = {**messages[0], "content": messages[0]["content"] + "\n" + note}
            else:
                messages.insert(0, {"role": "system", "content": note})
            answer = self._call("/v1/chat/completions", body, left)
        return from_openai(kind, request["model"], answer, time.monotonic() - started)

    def describe(self, request: dict, timeout: float) -> dict:
        """One Nextcloud answer; asks once more when it is malformed or has foreign words."""
        def faults(answer: dict) -> tuple[list[str], list[str]]:
            return (window_faults(answer["response"], request["prompt"]),
                    stray_words(answer["response"], request["prompt"]))

        system, started = NEXTCLOUD_CONTRACT["system"], time.monotonic()
        first = self.run("generate", {**request, "system": system}, timeout)
        shape, stray = faults(first)
        left = timeout - (time.monotonic() - started)
        if not (shape or stray) or left < 60:
            return first
        if shape:
            system += " В прошлом ответе была ошибка формы, нужно: " + "; ".join(shape) + "."
        if stray:
            system += " В прошлом ответе были чужие слова, обойдись без них: " + ", ".join(stray[:20])
        second = self.run("generate", {**request, "system": system}, left)
        # A well-formed answer matters more than a foreign word in it.
        better = (second["done_reason"] == "stop"
                  and tuple(map(len, faults(second))) < (len(shape), len(stray)))
        return second if better else first
