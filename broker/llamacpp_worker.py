"""Opt-in MAIN-PC one-shot worker. Never start it implicitly from the broker.

Standard-library only; Windows-compatible. The durable journal is a receipt
ledger, NOT a queue: busy requests are rejected, never scheduled locally.
A pending receipt survives a crash and fails closed on restart.
"""
import argparse
import hashlib
import hmac
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .llamacpp import MODEL, MAX_GENERATE_REQUEST, MAX_RESPONSE, normalize, request_id

RUN_SECONDS = 300


def file_hash(path):
    with open(path, "rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


class Worker:
    def __init__(self, state_dir, executable, model_path, executable_sha256, model_sha256,
                 *, popen=subprocess.Popen):
        self.state_dir = Path(state_dir).resolve()
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.executable, self.model_path = Path(executable).resolve(), Path(model_path).resolve()
        for path, expected in ((self.executable, executable_sha256), (self.model_path, model_sha256)):
            if not isinstance(expected, str) or len(expected) != 64 or file_hash(path) != expected:
                raise ValueError("llama.cpp artifact digest mismatch")
        self.fingerprints = {p: p.stat() for p in (self.executable, self.model_path)}
        self.popen, self.lock = popen, threading.RLock()
        self.db = sqlite3.connect(self.state_dir / "receipts.sqlite3", check_same_thread=False)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("CREATE TABLE IF NOT EXISTS receipts (request_id TEXT PRIMARY KEY, "
                        "input_hash TEXT, state TEXT NOT NULL, receipt TEXT)")
        self.db.commit()

    def _pending(self):
        return self.db.execute("SELECT 1 FROM receipts WHERE state='pending' LIMIT 1").fetchone() is not None

    def status(self):
        with self.lock:
            return {"protocol": "llamacpp-one-shot-v1", "model": MODEL, "idle": not self._pending()}

    def receipt(self, rid):
        with self.lock:
            row = self.db.execute("SELECT receipt FROM receipts WHERE request_id=?", (request_id(rid),)).fetchone()
            if row is None:
                raise KeyError("unknown request")
            return json.loads(row[0]) if row[0] else {
                "request_id": rid, "model": MODEL, "state": "pending", "gpu_released": False}

    def release(self, rid):
        rid = request_id(rid)
        with self.lock, self.db:
            self.db.execute("BEGIN IMMEDIATE")
            # No cancellation, no PID matching, no kill-by-name. A pending CLI
            # (even from an earlier worker instance) still owns the whole GPU.
            if self._pending():
                return {"request_id": rid, "model": MODEL, "gpu_released": False}
            row = self.db.execute("SELECT receipt FROM receipts WHERE request_id=?", (rid,)).fetchone()
            if row is None:
                value = {"request_id": rid, "model": MODEL, "state": "sealed", "gpu_released": True}
                self.db.execute("INSERT INTO receipts VALUES(?,NULL,'sealed',?)", (rid, json.dumps(value)))
                return value
            return json.loads(row[0])

    def run(self, rid, payload):
        rid, payload = request_id(rid), normalize(payload)
        digest = hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()
        with self.lock, self.db:
            self.db.execute("BEGIN IMMEDIATE")
            row = self.db.execute("SELECT input_hash,state FROM receipts WHERE request_id=?", (rid,)).fetchone()
            if row is not None:
                if row[0] != digest:
                    raise ValueError("request identity conflict or sealed request")
                return self.receipt(rid)  # terminal replay; never a second CLI
            if self._pending():
                raise ValueError("llama.cpp worker busy or crash outcome unknown")
            for path, before in self.fingerprints.items():
                after = path.stat()
                if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
                    raise ValueError("llama.cpp artifact changed since digest verification")
            self.db.execute("INSERT INTO receipts VALUES(?,?,'pending',NULL)", (rid, digest))
        # Receipt is committed before Popen. Any failure without process-exit
        # proof leaves 'pending', including process death during Popen/wait.
        with tempfile.TemporaryDirectory(prefix=rid + "-", dir=self.state_dir) as temp:
            prompt, output = Path(temp) / "prompt.txt", Path(temp) / "output.txt"
            prompt.write_bytes(payload["prompt"].encode("utf-8"))
            options = payload["options"]
            command = [str(self.executable), "--model", str(self.model_path),
                       "--file", str(prompt), "--output-file", str(output),
                       "--ctx-size", str(options["num_ctx"]), "--n-predict", str(options["num_predict"]),
                       "--gpu-layers", "999", "--single-turn", "--simple-io", "--offline",
                       "--no-warmup", "--no-escape", "--no-show-timings", "--no-display-prompt"]
            # Ignore caller-inherited llama defaults (remote server, downloads,
            # larger contexts, logging prompts, etc). No shell or user argv.
            env = {k: v for k, v in os.environ.items() if not k.startswith("LLAMA_")}
            process = None
            try:
                process = self.popen(command, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                     stderr=subprocess.DEVNULL, shell=False, env=env)
                try:
                    code = process.wait(timeout=RUN_SECONDS)
                    state = "completed" if code == 0 else "failed"
                except subprocess.TimeoutExpired:
                    process.kill()  # exact child only, never another model/service
                    code = process.wait(timeout=10)
                    state = "failed"
            except OSError:
                if process is not None:
                    raise  # exit unknown: preserve pending forever, no release
                code, state = None, "failed"  # Popen failed: no process exists
            result = None
            if state == "completed":
                try:
                    prefix = "User:\n" + payload["prompt"] + "\n\nAssistant:\n"
                    # Account for the echoed input and Windows CRLF expansion;
                    # enforce the normalized reply byte bound separately below.
                    if output.stat().st_size > 2 * (len(prefix.encode("utf-8")) + MAX_RESPONSE // 2):
                        raise ValueError("transcript exceeds bound")
                    text = output.read_text(encoding="utf-8")
                    reply = text[len(prefix):]
                    if (not text.startswith(prefix) or not reply.strip()
                            or len(reply.encode("utf-8")) > MAX_RESPONSE // 2):
                        raise ValueError("CLI did not produce a bounded nonempty transcript")
                    result = {"executor": "llamacpp", "model": MODEL,
                              "response": reply.strip(), "process_exit_code": code,
                              "completion_verified": False}
                except (OSError, UnicodeError, ValueError):
                    state = "failed"
            value = {"request_id": rid, "model": MODEL, "state": state,
                     "gpu_released": True, "result": result, "process_exit_code": code}
            with self.lock, self.db:
                self.db.execute("UPDATE receipts SET state=?,receipt=? WHERE request_id=?",
                                (state, json.dumps(value), rid))
            return value


def serve(worker, token, host="127.0.0.1", port=8093):
    if len(token) < 32:
        raise ValueError("worker requires a private token of at least 32 characters")

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass  # no credentials, prompts, or result contents in access logs

        def _reply(self, code, value):
            data = json.dumps(value).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            try:
                self.wfile.write(data)
            except (BrokenPipeError, ConnectionResetError):
                pass  # durable receipt already stored; reconnect is read-only

        def _handle(self, post=False):
            if not hmac.compare_digest(self.headers.get("Authorization", ""), "Bearer " + token):
                return self._reply(401, {"error": "unauthorized"})
            try:
                self.connection.settimeout(10)
                if post:
                    size = int(self.headers.get("Content-Length", "0"))
                    limit = MAX_GENERATE_REQUEST if self.path == "/v1/run" else 128 * 1024
                    if not 1 <= size <= limit:
                        raise ValueError("bounded request body required")
                    value = json.loads(self.rfile.read(size))
                    if not isinstance(value, dict):
                        raise ValueError("object body required")
                    if self.path == "/v1/run" and set(value) == {"request_id", "payload"}:
                        result = worker.run(value["request_id"], value["payload"])
                    elif self.path == "/v1/release" and set(value) == {"request_id"}:
                        result = worker.release(value["request_id"])
                    else:
                        raise ValueError("unknown operation")
                elif self.path == "/v1/status":
                    result = worker.status()
                elif self.path.startswith("/v1/requests/"):
                    result = worker.receipt(self.path[len("/v1/requests/"):])
                else:
                    raise KeyError("unknown operation")
                self._reply(200, result)
            except (ValueError, TypeError, KeyError):
                self._reply(400, {"error": "invalid request or worker busy"})
            except Exception:
                self._reply(503, {"error": "executor unavailable; reconcile durable receipt"})

        def do_GET(self):
            self._handle()

        def do_POST(self):
            self._handle(True)

    return ThreadingHTTPServer((host, port), Handler)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, help="private JSON config on MAIN-PC")
    args = parser.parse_args()
    config = json.loads(Path(args.config).read_text(encoding="utf-8"))
    token = Path(config["token_file"]).read_text(encoding="utf-8").strip()
    worker = Worker(config["state_dir"], config["executable"], config["model_path"],
                    config["executable_sha256"], config["model_sha256"])
    serve(worker, token, config.get("bind", "127.0.0.1"), config.get("port", 8093)).serve_forever()


if __name__ == "__main__":
    main()
