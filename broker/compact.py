"""Copy a broker database into a new compact one, applying rotation on the way.

    python3 -m broker.compact OLD NEW

The old file is opened read-only and never changed, so going back is just a
matter of pointing the service at it again. Stop the broker first for the real
switch; a rehearsal can run against a live database.
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import time
from pathlib import Path

from .bodies import BodyStore
from .policy import RETENTION_DEFAULTS
from .service import Broker

BODY_SECONDS = RETENTION_DEFAULTS["unacked_terminal_retention_seconds"]
HISTORY_SECONDS = RETENTION_DEFAULTS["metadata_retention_seconds"]
TERMINAL = "('completed','failed','cancelled')"
# Filled by triggers on jobs, by the new schema itself, or by SQLite.
SKIPPED = {"jobs", "storage_source_usage", "broker_schema_migrations", "sqlite_sequence"}


def _columns(db, schema, table):
    return [row[1] for row in db.execute(f"PRAGMA {schema}.table_info({table})")]


def compact(old: Path, new: Path, *, now: float | None = None, live: bool = False) -> dict:
    now = time.time() if now is None else now
    old, new = Path(old).resolve(strict=True), Path(new).absolute()
    bodies = BodyStore(str(new), sync=False)
    if new.exists() or bodies.directory.exists():
        raise ValueError(f"{new} or its body directory already exists")
    new.touch(mode=0o600)
    Broker(new, None, None).db.close()

    db = sqlite3.connect(new, uri=True, isolation_level=None)
    try:
        db.execute("PRAGMA synchronous=OFF")  # the file is unused until we return
        db.execute("PRAGMA cache_size=-65536")
        db.execute("ATTACH ? AS old", (old.as_uri() + "?mode=ro",))
        db.execute("BEGIN")
        running = db.execute("SELECT count(*) FROM old.jobs WHERE state IN "
                             "('running','cancel_requested')").fetchone()[0]
        if running and not live:
            raise ValueError(f"{running} job(s) are still running")

        names = [name for name in _columns(db, "main", "jobs") if name in _columns(db, "old", "jobs")]
        body_until = f"coalesce(body_retention_until,finished+{BODY_SECONDS})"
        history_until = f"coalesce(metadata_retention_until,finished+{HISTORY_SECONDS})"
        # A producer that never confirmed its result still owns that result.
        expired = (f"state IN {TERMINAL} AND {body_until}<=:now AND NOT (state='completed' "
                   "AND result_storage_mode!='broker_temporary' AND delivery_state!='acked')")
        dates = {"body_retention_until": f"CASE WHEN state IN {TERMINAL} THEN {body_until} END",
                 "metadata_retention_until": f"CASE WHEN state IN {TERMINAL} THEN {history_until} END"}
        emptied = {**dates, "payload": "'{}'", "result_json": "NULL",
                   "compaction_state": "'metadata_only'", "compacted_at": "coalesce(compacted_at,:now)"}
        target = f"INSERT INTO jobs({','.join(names)}) "
        cleared = db.execute(target + f"SELECT {','.join(emptied.get(n, n) for n in names)} "
                             f"FROM old.jobs WHERE {expired}", {"now": now}).rowcount
        place = names.index("payload"), names.index("id"), names.index("state")
        kept = files = 0
        insert = target + f"VALUES({','.join('?' * len(names))})"
        for row in db.execute(f"SELECT {','.join(dates.get(n, n) for n in names)} FROM old.jobs "
                              f"WHERE NOT ({expired})", {"now": now}):
            values = list(row)
            payload, job_id, state = (values[index] for index in place)
            text = "{}" if state == "completed" else bodies.store(job_id, json.loads(payload))
            files += text != "{}" and len(text) < len(payload)
            values[place[0]] = text
            db.execute(insert, values)
            kept += 1

        copied = {}
        old_tables = {row[0] for row in db.execute("SELECT name FROM old.sqlite_master WHERE type='table'")}
        for (table,) in db.execute("SELECT name FROM main.sqlite_master WHERE type='table'").fetchall():
            if table in SKIPPED or table not in old_tables:
                continue
            shared = [n for n in _columns(db, "main", table) if n in _columns(db, "old", table)]
            fields = ",".join(shared)
            copied[table] = db.execute(f"INSERT OR REPLACE INTO main.{table}({fields}) "
                                       f"SELECT {fields} FROM old.{table}").rowcount
        db.execute("UPDATE job_artifacts SET state='deleted',deleted_at=? WHERE state!='acked' "
                   "AND job_id IN (SELECT id FROM jobs WHERE compaction_state='metadata_only')", (now,))
        before, after = (dict(db.execute(f"SELECT state,count(*) FROM {schema}.jobs GROUP BY state"))
                         for schema in ("old", "main"))
        if before != after:
            raise RuntimeError(f"job counts differ: {before} != {after}")
        db.execute("COMMIT")
        db.execute("DETACH old")
        db.execute("PRAGMA synchronous=FULL")
        if db.execute("PRAGMA quick_check").fetchone()[0] != "ok":
            raise RuntimeError("the new database failed its integrity check")
        db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        if hasattr(os, "sync"):
            os.sync()
    finally:
        db.close()
    return {"states": after, "cleared": cleared, "kept": kept, "files": files, "tables": copied,
            "old_bytes": old.stat().st_size, "new_bytes": new.stat().st_size,
            "file_bytes": sum(f.stat().st_size for f in bodies.directory.glob("*"))
            if bodies.directory.exists() else 0}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("old", type=Path)
    parser.add_argument("new", type=Path)
    parser.add_argument("--rehearsal", action="store_true", help="allow running jobs in the source")
    args = parser.parse_args()
    started = time.time()
    report = compact(args.old, args.new, live=args.rehearsal)
    print(json.dumps({**report, "seconds": round(time.time() - started, 1)}, indent=1))


if __name__ == "__main__":
    main()
