"""One-shot llama.cpp executor inside the existing durable GPU queue.

No scheduler, warm pool, or direct caller route lives here. An uncertain remote
outcome retains the broker's existing GPU fence until an exact receipt seals it.
"""
import json
import time
import urllib.request
import uuid
from urllib.parse import urlsplit

PROFILE = "inkling-llamacpp-v1"
SOURCE = "llamacpp"
MODEL = "hf.co/AtomicChat/Inkling-2-Mini-Uncensored-GGUF:IQ2_M"
PREFIX = "llamacpp|"
MAX_RESPONSE = 2 * 1024 * 1024
# UTF-8 byte limit, independent of token count; the CLI tokenizer determines
# whether a prompt and its output budget fit the requested context.
MAX_PROMPT = 4 * 1024 * 1024
# Pinned GGUF metadata: inkling2_loop.context_length=1048576. This is an
# admission ceiling, NOT a measured GPU capacity or a new default allocation.
MAX_CONTEXT = 1_048_576
# JSON can escape one UTF-8 control byte as six ASCII bytes. Include room for
# the fixed model/options/request envelope so every valid prompt can travel.
MAX_GENERATE_REQUEST = 6 * MAX_PROMPT + 16 * 1024
MAX_OUTPUT = 4_096


def normalize(payload):
    if not isinstance(payload, dict) or set(payload) - {"prompt", "options", "model"}:
        raise ValueError("llama.cpp accepts prompt and bounded options only")
    prompt = payload.get("prompt")
    if (not isinstance(prompt, str) or not prompt.strip() or "\0" in prompt
            or prompt.startswith("/") or prompt.endswith("\n")
            or len(prompt.encode("utf-8")) > MAX_PROMPT):
        raise ValueError("llama.cpp prompt must be bounded text, not a CLI command")
    if payload.get("model", MODEL) != MODEL:
        raise ValueError("llama.cpp model is pinned")
    options = payload.get("options", {})
    if not isinstance(options, dict) or set(options) - {"num_ctx", "num_predict"}:
        raise ValueError("llama.cpp supports num_ctx and num_predict only")
    normalized = {}
    for key, default, ceiling in (("num_ctx", 4096, MAX_CONTEXT), ("num_predict", 64, MAX_OUTPUT)):
        value = options.get(key, default)
        if type(value) is not int or not 1 <= value <= ceiling:
            raise ValueError(f"llama.cpp {key} outside bounded profile")
        if key == "num_predict" and "num_ctx" in normalized and value >= normalized["num_ctx"]:
            raise ValueError("llama.cpp num_predict must stay below num_ctx")
        normalized[key] = value
    return {"prompt": prompt, "model": MODEL, "options": normalized}


def validate_result(value):
    if (not isinstance(value, dict) or value.get("executor") != "llamacpp"
            or value.get("model") != MODEL
            or type(value.get("process_exit_code")) is not int or value["process_exit_code"] != 0
            or value.get("completion_verified") is not False
            or not isinstance(value.get("response"), str) or not value["response"].strip()
            or len(value["response"].encode("utf-8")) > MAX_RESPONSE // 2):
        raise RuntimeError("llama.cpp result contract not confirmed")
    return value


def request_id(value):
    if not isinstance(value, str) or str(uuid.UUID(value)) != value:
        raise ValueError("canonical request UUID required")
    return value


class LlamaCppHTTP:
    def __init__(self, base_url, token, *, chat_enabled=False):
        url = urlsplit(base_url)
        if (url.scheme not in {"http", "https"} or not url.hostname
                or url.username or url.password or url.path not in {"", "/"}
                or url.query or url.fragment or len(token) < 32):
            raise ValueError("llama.cpp requires an origin and a private token")
        self.base_url, self.token = base_url.rstrip("/"), token
        self.chat_enabled = bool(chat_enabled)

    def _request(self, path, body=None, timeout=5):
        req = urllib.request.Request(self.base_url + path,
            data=None if body is None else json.dumps(body).encode(),
            headers={"Authorization": "Bearer " + self.token,
                     "Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=timeout) as response:
            raw = response.read(MAX_RESPONSE + 1)
        if len(raw) > MAX_RESPONSE:
            raise RuntimeError("llama.cpp response exceeds bound")
        result = json.loads(raw)
        if not isinstance(result, dict):
            raise RuntimeError("llama.cpp response must be an object")
        return result

    def status(self):
        value = self._request("/v1/status")
        if (value.get("protocol") != "llamacpp-one-shot-v1"
                or value.get("model") != MODEL or value.get("idle") is not True):
            raise RuntimeError("llama.cpp worker not confirmed idle")
        return value

    def reconcile(self, broker, fence, *, recover_result=True):
        try:
            from . import llamacpp_chat
            chat = fence["request_id"].startswith(llamacpp_chat.PREFIX)
            prefix = llamacpp_chat.PREFIX if chat else PREFIX
            rid = request_id(fence["request_id"][len(prefix):])
            # Atomically tombstone an unseen request too, so a delayed POST
            # cannot allocate after the fence has been released.
            value = self._request("/v1/release", {"request_id": rid})
            if (value.get("request_id") == rid and value.get("gpu_released") is True
                    and value.get("model") == MODEL
                    and value.get("state") in {"sealed", "completed", "failed"}):
                if value["state"] == "completed":
                    if chat and value.get("operation") != "chat":
                        return False
                    (llamacpp_chat.validate_result if chat else validate_result)(value.get("result"))
                    if recover_result and not broker.recover_llamacpp_result(fence, value["result"]):
                        return False
                broker.clear_executor_fence(fence["request_id"])
                return broker.executor_fence() is None
        except Exception:
            pass
        return False

    def run(self, broker, row, timeout):
        return self._run(broker, row, timeout, chat=False)

    def run_chat(self, broker, row, timeout):
        if not self.chat_enabled:
            raise RuntimeError("llama.cpp chat disabled")
        return self._run(broker, row, timeout, chat=True)

    def _run(self, broker, row, timeout, *, chat):
        from . import llamacpp_chat
        payload = (llamacpp_chat.normalize if chat else normalize)(json.loads(row["payload"]))
        status = self.status()  # capability check before touching any resident model
        if chat and status.get("chat_one_shot") is not True:
            raise RuntimeError("llama.cpp worker lacks structured chat capability")
        rid = str(uuid.uuid4())
        encoded = (llamacpp_chat.PREFIX if chat else PREFIX) + rid
        broker.set_executor_fence(encoded, row["id"])
        deadline = time.monotonic() + min(300, timeout)
        uploaded = False
        try:
            requested = set()
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("Ollama unload not confirmed before llama.cpp")
                observed = broker.ollama.ps(timeout_seconds=min(5, remaining))
                if (not isinstance(observed, dict) or not isinstance(observed.get("models"), list)
                        or any(not isinstance(m, dict) or not isinstance(m.get("name"), str)
                               or not m["name"] for m in observed["models"])):
                    raise RuntimeError("Ollama residency unknown")
                residents = {m["name"] for m in observed["models"]}
                if not residents:
                    break
                for model in sorted(residents - requested):
                    broker.ollama.unload(model, timeout_seconds=max(.001, deadline - time.monotonic()))
                    requested.add(model)
                time.sleep(min(.1, max(0, deadline - time.monotonic())))
            broker._loaded_models_cache = []
            uploaded = True
            receipt = self._request("/v1/chat" if chat else "/v1/run", {"request_id": rid, "payload": payload},
                                    timeout=timeout + 5)
            if (receipt.get("request_id") != rid or receipt.get("model") != MODEL
                    or receipt.get("gpu_released") is not True
                    or receipt.get("state") != "completed"
                    or not isinstance(receipt.get("result"), dict)):
                raise RuntimeError("llama.cpp did not return a completed, released receipt")
            if chat and receipt.get("operation") != "chat":
                raise RuntimeError("llama.cpp chat receipt operation mismatch")
            return (llamacpp_chat.validate_result if chat else validate_result)(receipt["result"])
        finally:
            # An uncertain POST keeps both custody and exact result identity.
            # A later dispatcher tick imports its receipt before clearing it;
            # never turn a lost response into a second inference or lost output.
            if not uploaded:
                self.reconcile(broker, {"request_id": encoded, "job_id": row["id"]}, recover_result=False)
