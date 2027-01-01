#!/usr/bin/env python3
"""The GPU workers' HTTP service with the laptop's models.

    laptop_worker.py --env FILE gigaam|whisper
"""
import argparse
import logging
import os
import threading
from pathlib import Path

from gigaam_worker import (Config, WorkerServer, check_ffmpeg, cleanup_stale_jobs, env_int,
                           load_env_file, model_idle_monitor)
from laptop_engines import LaptopGigaAMEngine, LaptopWhisperEngine


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env", type=Path, required=True)
    parser.add_argument("engine", choices=("gigaam", "whisper"))
    args = parser.parse_args()
    load_env_file(args.env)
    os.environ.setdefault("FFMPEG", "ffmpeg")
    config = Config.from_environment()
    threads = env_int("THREADS", 4, minimum=1)
    if args.engine == "gigaam":
        engine = LaptopGigaAMEngine(config.cache_dir, ffmpeg=config.ffmpeg, threads=threads)
    else:
        engine = LaptopWhisperEngine(
            config.cache_dir, Path(os.environ["WHISPER_GLOSSARY"]), ffmpeg=config.ffmpeg, threads=threads,
            binary=Path(os.environ["WHISPER_SERVER"]), prompt_file=Path(os.environ["WHISPER_PROMPT_FILE"]))
    check_ffmpeg(config.ffmpeg)
    logging.basicConfig(level=logging.INFO)
    config.temp_dir.mkdir(parents=True, exist_ok=True)
    server = WorkerServer((config.bind_host, config.port), config, engine=engine, model_id=engine.model_id)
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
    raise SystemExit(main())
