"""Large request bodies live in compressed files next to the database.

SQLite keeps a small stub with the model name (the scheduler reads
``$.model``) and the digest. The file name is the job id, never anything the
client sent. Files are written before the row is inserted; ``sweep`` removes
the ones no row refers to, so a crash at any point leaves at most an orphan.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
import time
import zlib
from pathlib import Path

INLINE_LIMIT = 64 * 1024
MARK = "$body"
STUB_PREFIX = '{"' + MARK + '":'
ORPHAN_AGE_SECONDS = 3600
NAME_RE = re.compile(r"^[0-9a-f-]{36}\.json\.z$")


class BodyUnavailable(RuntimeError):
    """The stored request body is missing or damaged."""


class BodyStore:
    def __init__(self, database: str, *, sync: bool = True):
        # Without sync the caller flushes the whole batch itself (see compact.py).
        self.sync = sync
        self.directory = None if database == ":memory:" else Path(f"{database}.bodies")

    def _path(self, job_id: str) -> Path:
        return self.directory / f"{job_id}.json.z"

    def store(self, job_id: str, payload: dict) -> str:
        """Return the text for ``jobs.payload``; write a file if it is large."""
        text = json.dumps(payload)
        if self.directory is None or len(text) <= INLINE_LIMIT:
            return text
        raw = text.encode()
        self.directory.mkdir(mode=0o700, exist_ok=True)
        descriptor, temporary = tempfile.mkstemp(dir=self.directory, suffix=".tmp")
        try:
            with os.fdopen(descriptor, "wb") as file:
                # Level 1 undoes the base64 overhead of audio at disk speed.
                file.write(zlib.compress(raw, 1))
                if self.sync:
                    file.flush()
                    os.fsync(file.fileno())
            os.replace(temporary, self._path(job_id))
        except BaseException:
            Path(temporary).unlink(missing_ok=True)
            raise
        if self.sync and os.name == "posix":
            directory = os.open(self.directory, os.O_RDONLY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        stub = {MARK: hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}
        if "model" in payload:
            stub["model"] = payload["model"]
        return json.dumps(stub)

    def load(self, job_id: str, text: str) -> str:
        if not text.startswith(STUB_PREFIX):
            return text
        try:
            raw = zlib.decompress(self._path(job_id).read_bytes())
        except (OSError, zlib.error, AttributeError) as exc:
            raise BodyUnavailable("stored request body is unavailable") from exc
        if hashlib.sha256(raw).hexdigest() != json.loads(text)[MARK]:
            raise BodyUnavailable("stored request body is damaged")
        return raw.decode()

    def discard(self, job_id: str) -> None:
        if self.directory is not None:
            self._path(job_id).unlink(missing_ok=True)

    def sweep(self, db, lock) -> int:
        """Delete files whose job is gone or no longer refers to a file."""
        if self.directory is None or not self.directory.is_dir():
            return 0
        removed, oldest = 0, time.time() - ORPHAN_AGE_SECONDS
        for entry in os.scandir(self.directory):
            try:
                if entry.stat().st_mtime > oldest:
                    continue
            except FileNotFoundError:
                continue
            if entry.name.endswith(".tmp"):
                keep = False
            elif NAME_RE.match(entry.name):
                with lock:
                    row = db.execute("SELECT substr(payload,1,?) FROM jobs WHERE id=?",
                                     (len(STUB_PREFIX), entry.name[:36])).fetchone()
                keep = row is not None and row[0] == STUB_PREFIX
            else:
                continue
            if not keep:
                Path(entry.path).unlink(missing_ok=True)
                removed += 1
        return removed
