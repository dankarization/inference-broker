"""Bounded native Ollama chat <-> structured llama-server translation.

No scheduling and no prompt flattening. Caller must use the broker's durable
queue and GPU fence. Unsupported input and incomplete tool calls fail closed.
"""
from copy import deepcopy
import json
import math
import re

from .llamacpp import MODEL, MAX_RESPONSE

PROFILE = "openclaw-inkling-llamacpp-v1"
PREFIX = "llamacpp-chat|"
MAX_REQUEST = 1024 * 1024
MAX_CONTEXT = 65_536
MAX_OUTPUT = 4_096
NAME = re.compile(r"[A-Za-z0-9_-]{1,128}")
IDENTITY = re.compile(r"[A-Za-z0-9_.:-]{1,128}")


def _json(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))


def _object_arguments(value):
    def pairs(items):
        result = {}
        for key, val in items:
            if key in result:
                raise ValueError("duplicate tool argument key")
            result[key] = val
        return result
    if isinstance(value, str):
        value = json.loads(value, object_pairs_hook=pairs,
                           parse_constant=lambda _: (_ for _ in ()).throw(ValueError("nonfinite argument")))
    if not isinstance(value, dict):
        raise ValueError("tool arguments must be a JSON object")
    _json(value)
    return deepcopy(value)


def _name(value):
    if not isinstance(value, str) or NAME.fullmatch(value) is None:
        raise ValueError("bounded function name required")
    return value


def normalize(request):
    if not isinstance(request, dict) or set(request) - {
        "model", "messages", "tools", "stream", "options", "think", "format",
        "truncate", "shift", "keep_alive"
    }:
        raise ValueError("unsupported Inkling chat fields")
    if request.get("model", MODEL) != MODEL:
        raise ValueError("Inkling chat model is pinned")
    if type(request.get("stream", True)) is not bool:
        raise ValueError("stream must be boolean")
    if request.get("truncate", False) is not False or request.get("shift", False) is not False:
        raise ValueError("context truncation and shifting are forbidden")
    if request.get("keep_alive", 0) not in (0, "0", "0s"):
        raise ValueError("ephemeral Inkling chat cannot keep a model resident")
    if len(_json(request).encode()) > MAX_REQUEST:
        raise ValueError("Inkling chat request exceeds 1 MiB")

    tools = request.get("tools", [])
    if not isinstance(tools, list) or len(tools) > 128:
        raise ValueError("bounded tool definitions required")
    names = set()
    for tool in tools:
        if not isinstance(tool, dict) or set(tool) != {"type", "function"} or tool["type"] != "function":
            raise ValueError("function tools required")
        fn = tool["function"]
        if not isinstance(fn, dict) or set(fn) - {"name", "description", "parameters"}:
            raise ValueError("unsupported function definition")
        name = _name(fn.get("name"))
        if name in names or not isinstance(fn.get("parameters"), dict):
            raise ValueError("unique functions and object schemas required")
        if "description" in fn and not isinstance(fn["description"], str):
            raise ValueError("function description must be text")
        names.add(name)

    messages = deepcopy(request.get("messages"))
    if not isinstance(messages, list) or not 1 <= len(messages) <= 512:
        raise ValueError("bounded chat history required")
    pending, seen = {}, set()
    for i, message in enumerate(messages):
        if (not isinstance(message, dict) or message.get("role") not in {"system", "user", "assistant", "tool"}
                or not isinstance(message.get("content"), str) or "\0" in message["content"]
                or set(message) - {"role", "content", "thinking", "tool_calls", "tool_call_id", "tool_name"}):
            raise ValueError("text-only chat messages required")
        role = message["role"]
        if role != "tool" and pending:
            raise ValueError("all tool calls must be resolved before the next message")
        if "thinking" in message and (role != "assistant" or not isinstance(message["thinking"], str)):
            raise ValueError("thinking must be assistant text")
        if role != "tool" and any(k in message for k in ("tool_call_id", "tool_name")):
            raise ValueError("tool identity belongs to tool messages")
        if "tool_calls" in message:
            calls = message["tool_calls"]
            if role != "assistant" or not isinstance(calls, list) or not 1 <= len(calls) <= 128:
                raise ValueError("bounded assistant tool calls required")
            replies = []
            for later in messages[i + 1:]:
                if not isinstance(later, dict) or later.get("role") != "tool":
                    break
                replies.append(later)
            missing_names = [c.get("function", {}).get("name") for c in calls
                             if isinstance(c, dict) and not c.get("id")]
            for j, call in enumerate(calls):
                if (not isinstance(call, dict) or set(call) - {"id", "type", "function"}
                        or call.get("type", "function") != "function"):
                    raise ValueError("invalid tool call")
                fn = call.get("function")
                if not isinstance(fn, dict) or set(fn) != {"name", "arguments"}:
                    raise ValueError("invalid tool function")
                name = _name(fn["name"])
                # Past calls remain part of exact history even if the current
                # tool policy/catalogue changed. Only newly returned calls must
                # be advertised in this request.
                fn["arguments"] = _object_arguments(fn["arguments"])
                rid = call.get("id")
                if rid is None:
                    matches = [r for r in replies if r.get("tool_name") == name
                               or (len(calls) == 1 and "tool_name" not in r)]
                    if missing_names.count(name) != 1 or len(matches) > 1:
                        raise ValueError("ambiguous missing tool identity")
                    rid = matches[0].get("tool_call_id") if matches else None
                    rid = rid or f"oc_hist_{i}_{j}"
                if not isinstance(rid, str) or IDENTITY.fullmatch(rid) is None or rid in seen:
                    raise ValueError("unique bounded tool call identity required")
                seen.add(rid)
                call["id"] = rid
                pending[rid] = name
        if role == "tool":
            rid = message.get("tool_call_id")
            name = message.get("tool_name")
            if name is not None:
                _name(name)
            if rid is None:
                matches = [key for key, val in pending.items() if name is None or name == val]
                if len(matches) != 1:
                    raise ValueError("ambiguous tool response")
                rid = matches[0]
            if not isinstance(rid, str) or rid not in pending or (name is not None and name != pending[rid]):
                raise ValueError("unmatched tool response")
            message["tool_call_id"] = rid
            pending.pop(rid)
    if pending:
        raise ValueError("unresolved tool history")

    options = deepcopy(request.get("options", {}))
    bounds = {"temperature": (0, 5), "top_p": (0, 1), "min_p": (0, 1), "typical_p": (0, 1),
              "repeat_penalty": (0, 5), "presence_penalty": (-2, 2), "frequency_penalty": (-2, 2)}
    if not isinstance(options, dict) or set(options) - (set(bounds) | {
        "num_ctx", "num_predict", "top_k", "repeat_last_n", "seed", "stop"
    }):
        raise ValueError("unsupported Inkling sampler or hardware options")
    for key, default, ceiling in (("num_ctx", MAX_CONTEXT, MAX_CONTEXT), ("num_predict", MAX_OUTPUT, MAX_OUTPUT)):
        value = options.setdefault(key, default)
        if type(value) is not int or not 1 <= value <= ceiling:
            raise ValueError(f"Inkling {key} exceeds bounded chat profile")
    if options["num_predict"] >= options["num_ctx"]:
        raise ValueError("context must leave room for the prompt")
    for key, value in options.items():
        if key in bounds:
            lo, hi = bounds[key]
            if type(value) not in (int, float) or not math.isfinite(value) or not lo <= value <= hi:
                raise ValueError("invalid sampling option")
        elif key in {"top_k", "repeat_last_n", "seed"}:
            lo, hi = (-1, 2**32 - 1) if key == "seed" else ((-1, MAX_CONTEXT) if key == "repeat_last_n" else (0, 1024))
            if type(value) is not int or not lo <= value <= hi:
                raise ValueError("invalid integer sampler")
        elif key == "stop":
            if (not isinstance(value, list) or len(value) > 32
                    or any(not isinstance(v, str) or not v or len(v.encode()) > 256 for v in value)):
                raise ValueError("invalid stop strings")
    think = request.get("think", True)
    if type(think) is not bool and (not isinstance(think, str) or think not in {"low", "medium", "high", "xhigh", "max"}):
        raise ValueError("unsupported thinking mode")
    value = {"model": MODEL, "messages": messages, "options": options,
             "truncate": False, "shift": False, "think": think}
    if tools:
        value["tools"] = deepcopy(tools)
    if request.get("format") is not None:
        fmt = request["format"]
        if tools or (fmt != "json" and not isinstance(fmt, dict)):
            raise ValueError("format requires JSON/schema without tools")
        value["format"] = deepcopy(fmt)
    return value


def to_openai(request):
    value = normalize(request)
    options = value["options"]
    body = {"model": MODEL, "messages": [], "stream": False, "max_tokens": options["num_predict"],
            "_broker_num_ctx": options["num_ctx"]}
    for message in value["messages"]:
        item = {k: message[k] for k in ("role", "content", "tool_call_id") if k in message}
        if "thinking" in message:
            item["reasoning_content"] = message["thinking"]
        if "tool_calls" in message:
            item["tool_calls"] = [{"id": c["id"], "type": "function", "function": {
                "name": c["function"]["name"], "arguments": _json(c["function"]["arguments"])}}
                for c in message["tool_calls"]]
        body["messages"].append(item)
    for key, val in options.items():
        if key not in {"num_ctx", "num_predict"}:
            body[key] = val
    if value.get("tools"):
        body.update(tools=value["tools"], tool_choice="auto")
    think = value["think"]
    body["reasoning_effort"] = ("low" if think else "none") if type(think) is bool else think
    if "format" in value:
        body["response_format"] = ({"type": "json_object"} if value["format"] == "json" else
                                  {"type": "json_schema", "schema": value["format"]})
    return body


def from_openai(result, request):
    value = normalize(request)
    if (not isinstance(result, dict) or result.get("model") != MODEL
            or result.get("object") != "chat.completion"
            or not isinstance(result.get("choices"), list) or len(result["choices"]) != 1):
        raise ValueError("invalid server completion envelope")
    choice = result["choices"][0]
    if not isinstance(choice, dict) or type(choice.get("index")) is not int or choice["index"] != 0:
        raise ValueError("invalid completion choice")
    finish, msg = choice.get("finish_reason"), choice.get("message")
    if finish not in {"stop", "length", "tool_calls"} or not isinstance(msg, dict) or msg.get("role") != "assistant":
        raise ValueError("incomplete or invalid server completion")
    content, thinking = msg.get("content"), msg.get("reasoning_content")
    if content is not None and not isinstance(content, str):
        raise ValueError("invalid content")
    if thinking is not None and not isinstance(thinking, str):
        raise ValueError("invalid thinking")
    # Never expose a known unparsed Inkling/DeepSeek reasoning transcript as
    # visible answer text. The structured server parser must split it first.
    if content and any(marker in content for marker in (
            "[Start thinking]", "[End thinking]", "<think>", "</think>")):
        raise ValueError("server did not separate reasoning from answer")
    message = {"role": "assistant", "content": content or ""}
    if thinking:
        message["thinking"] = thinking
    calls = msg.get("tool_calls")
    names = {tool["function"]["name"] for tool in value.get("tools", [])}
    if calls:
        if finish != "tool_calls" or not isinstance(calls, list) or len(calls) > 128:
            raise ValueError("partial tool completion")
        projected, seen = [], set()
        for call in calls:
            if not isinstance(call, dict) or call.get("type") != "function":
                raise ValueError("invalid server tool call")
            rid, fn = call.get("id"), call.get("function")
            if (not isinstance(rid, str) or IDENTITY.fullmatch(rid) is None or rid in seen
                    or not isinstance(fn, dict) or fn.get("name") not in names):
                raise ValueError("unadvertised or ambiguous server tool call")
            seen.add(rid)
            projected.append({"id": rid, "type": "function", "function": {
                "name": fn["name"], "arguments": _object_arguments(fn.get("arguments"))}})
        message["tool_calls"] = projected
    elif finish == "tool_calls":
        raise ValueError("missing tool calls")
    if not message["content"] and not message.get("thinking") and not message.get("tool_calls"):
        raise ValueError("empty completion")
    out = {"model": MODEL, "message": message, "done": True,
           "done_reason": finish, "executor": "llamacpp-chat",
           "completion_verified": finish != "length"}
    usage = result.get("usage", {})
    if not isinstance(usage, dict):
        raise ValueError("invalid usage")
    for source, target in (("prompt_tokens", "prompt_eval_count"), ("completion_tokens", "eval_count")):
        if source in usage:
            if type(usage[source]) is not int or usage[source] < 0:
                raise ValueError("invalid usage counters")
            out[target] = usage[source]
    return validate_result(out)


def validate_result(result):
    if (not isinstance(result, dict) or result.get("model") != MODEL or result.get("done") is not True
            or result.get("executor") != "llamacpp-chat" or result.get("done_reason") not in {"stop", "length", "tool_calls"}
            or result.get("completion_verified") is not (result["done_reason"] != "length")
            or len(_json(result).encode()) > MAX_RESPONSE // 2):
        raise ValueError("invalid native Inkling completion")
    msg = result.get("message")
    if (not isinstance(msg, dict) or msg.get("role") != "assistant" or not isinstance(msg.get("content"), str)
            or ("thinking" in msg and not isinstance(msg["thinking"], str))):
        raise ValueError("invalid native assistant message")
    calls = msg.get("tool_calls")
    if calls:
        if result["done_reason"] != "tool_calls" or not isinstance(calls, list) or len(calls) > 128:
            raise ValueError("partial native tool completion")
        seen = set()
        for call in calls:
            if not isinstance(call, dict) or call.get("type") != "function":
                raise ValueError("invalid native tool")
            rid, fn = call.get("id"), call.get("function")
            if (not isinstance(rid, str) or IDENTITY.fullmatch(rid) is None or rid in seen
                    or not isinstance(fn, dict) or not isinstance(fn.get("arguments"), dict)):
                raise ValueError("invalid native tool identity")
            _name(fn.get("name"))
            _object_arguments(fn["arguments"])
            seen.add(rid)
    elif result["done_reason"] == "tool_calls":
        raise ValueError("missing native tool calls")
    if not msg["content"] and not msg.get("thinking") and not calls:
        raise ValueError("empty native completion")
    return result
