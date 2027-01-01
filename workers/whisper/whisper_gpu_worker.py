#!/usr/bin/env python3
"""Opt-in Whisper endpoint using the existing authenticated worker transport."""
from __future__ import annotations
import argparse
import logging
import os
import sys
import threading
from pathlib import Path
from dataclasses import replace as _voice_custody_replace
import time
from gigaam_worker import (Config, WorkerServer, load_env_file, check_ffmpeg,
                           start_process_deadline, stop_process_deadline,
                           cleanup_stale_jobs, model_idle_monitor)
from isolated_engine import IsolatedEngine, serve_child
from whisper_gpu_engine import WhisperGPUEngine

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env", type=Path, required=True)
    parser.add_argument("--check", action="store_true", help="Run a CUDA smoke test; no listener")
    parser.add_argument("--child", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    load_env_file(args.env)
    # Require a distinct listener and work directory: never silently take GigaAM defaults.
    for name in ("BIND_HOST", "PORT", "ALLOWED_SOURCES", "TEMP_DIR", "WHISPER_GLOSSARY", "WHISPER_PROMPT_FILE"):
        if not os.environ.get(name):
            parser.error(f"{name} is required")
    # Keep the Whisper model warm after a successful request, matching the
    # requested 20-minute idle policy. The shared worker monitor owns unloading;
    # request completion must not claim GPU release while the model remains.
    os.environ.setdefault("MODEL_IDLE_SECONDS", "1200")
    config = Config.from_environment()
    # Separate durable request state and temporary audio per listener.
    config = _voice_custody_replace(config, temp_dir=config.temp_dir /
        ("queue-custody-" + str(config.port)))
    if config.port == 18080:
        parser.error("PORT must differ from the existing GigaAM endpoint")
    engine = WhisperGPUEngine(config.cache_dir, Path(os.environ["WHISPER_GLOSSARY"]),
                             ffmpeg=config.ffmpeg,
                             min_free_mib=int(os.environ.get("WHISPER_MIN_FREE_MIB") or 0) or None,
                             prompt_file=Path(os.environ["WHISPER_PROMPT_FILE"]))
    if args.child:
        serve_child(engine)
    check_ffmpeg(config.ffmpeg)
    logging.basicConfig(level=logging.INFO)
    if args.check:
        watchdog = start_process_deadline(time.monotonic() + config.inference_timeout_seconds)
        try:
            engine.check_cuda()
        finally:
            stop_process_deadline(watchdog)
        print("CUDA Whisper smoke test passed; no listener started")
        return 0
    config.temp_dir.mkdir(parents=True, exist_ok=True)
    engine = IsolatedEngine(engine, [sys.executable, str(Path(__file__).resolve()),
                                     "--env", str(args.env.resolve()), "--child"])
    server = WorkerServer((config.bind_host, config.port), config, engine=engine, model_id=engine.model_id, track_requests=True)
    cleanup_stale_jobs(config.temp_dir)
    if config.model_idle_seconds:
        threading.Thread(target=model_idle_monitor, args=(server,), name="model-idle", daemon=True).start()
    try:
        server.serve_forever(poll_interval=0.5)
    finally:
        server.server_close()
        server.close_engine()
    return 1 if server.restart_required else 0

if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        # Never expose environment values through a configuration traceback.
        print(f"Whisper GPU startup failed ({type(exc).__name__})", file=sys.stderr)
        raise SystemExit(1)
