from __future__ import annotations

from copy import deepcopy
from contextlib import contextmanager
from dataclasses import replace
import math
import hashlib
import json
import logging
import os
import re
import sqlite3
import threading
import time
import traceback
import tempfile
import uuid
from pathlib import Path
from typing import Any

from .analytics import analytics_snapshot, attempt_history, audit_history
from .forecast import ForecastPolicy, ForecastSnapshotChanged
from .dashboard import MODEL_IDENTITY_SQL, history_display, snapshot as dashboard_snapshot
from .qwen_budget import (PROFILE as QWEN64_PROFILE, CONTRACT as QWEN64_CONTRACT,
                          snapshot as qwen64_snapshot, evidence as qwen64_evidence,
                          project as project_qwen64_evidence)
from .compat import (CompatibilityError, UNCENSORED_EVAL_PROFILES, NEXTCLOUD_PROFILES, NEXTCLOUD_SOURCES, GEMMA26_CONTRACT,
                     validate_nextcloud_payload,
                     validate_olya_decision_payload,
                     validate_olya_vision_payload,
                     validate_shutterstock_canary_payload,
                     validate_shutterstock_video_payload,
                     validate_syncopia_memory_payload, validate_uncensored_eval_payload)
from .profiles import EVALUATION_PROFILE_NAMES, OPENCLAW_EXECUTOR_PROFILE_NAMES, PROFILES
from . import nightly_eval, syncopia_daily, syncopia_summary
from .profiles import NIGHTLY_PROFILE_NAMES, VOICE_PROFILE_NAMES
from . import residency
from . import voice, llamacpp, llamacpp_chat, strata
from .evaluation import normalize_request as normalize_evaluation_request
from .evaluation import validate_result as validate_evaluation_result
from .bodies import MARK as BODY_MARK, BodyStore, BodyUnavailable
from .asr import PROFILE as ASR_PROFILE, validate_payload as validate_asr_payload
from .openclaw import (normalize_request as normalize_openclaw_request,
                       validate_result as validate_openclaw_result)
from .policy import (
    RETENTION_DEFAULTS,
    SourcePolicyError,
    normalize_source_policy,
    source_policy_write_lock,
)
from .storage import (
    DEFAULT_CHECKPOINT_INTERVAL_SECONDS,
    DEFAULT_JOURNAL_SIZE_LIMIT_BYTES,
    DEFAULT_MIN_FREE_SPACE_BYTES,
    DEFAULT_WAL_AUTOCHECKPOINT_PAGES,
    DEFAULT_WAL_BUDGET_BYTES,
    PUBLIC_JOB_PREDICATE,
    PRODUCER_STORAGE_JOB_PREDICATE,
    StorageManager,
    content_evidence,
    migrate_storage_schema,
)


LOGGER = logging.getLogger("ollama_inference_broker.audit")
# Producer-storage columns that public job views leave out.
LEGACY_HIDDEN_STORAGE_FIELDS = frozenset({
    "input_storage_mode", "input_ref", "input_hash", "input_bytes",
    "input_received_at", "result_storage_mode", "result_ref", "result_hash",
    "result_bytes", "delivery_state", "delivery_attempt_count",
    "last_delivery_at", "acked_at", "retention_until", "compaction_after",
    "artifact_schema_version", "compaction_state", "producer_attempt_id",
    "ack_required", "legacy_result_fallback", "quarantined_at", "compacted_at",
    "body_retention_until", "metadata_retention_until", "retention_class",
})
OBSERVER_READ_DEADLINE_SECONDS = 0.75
FORECAST_MAX_RAW_LANES = 512
SCHEDULING_HORIZON_SECONDS = 60 * 60
FORECAST_DEFAULT_EXECUTION_SECONDS = 300.0
# Source-local model turns; never preempt an attempt already holding the slot.
MODEL_BATCH_MAX_JOBS = 10
MODEL_BATCH_MAX_SECONDS = 300.0
MODEL_BATCH_MAX_WAIT_SECONDS = 600.0
# Legacy queued rows may lack a model (profile fallback) or valid JSON. Keep
# this expression identical in the two indexes and their bounded seek queries.
QUEUED_MODEL_SQL = "CASE WHEN json_valid(payload) THEN json_extract(payload,'$.model') END"
SOURCE_PRIORITY_SQL = ("CASE WHEN source='nextcloud' AND nextcloud_priority='new_upload' "
                       "THEN 0 ELSE 1 END")
MAX_ERROR_SUMMARY_CHARACTERS = 1024
DASHBOARD_VALIDATOR_INTERVAL_SECONDS = 30.0


def bounded_error_summary(error: BaseException) -> str:
    value = str(error)
    return value[:MAX_ERROR_SUMMARY_CHARACTERS]


class SourceAdmissionBlocked(Exception):
    """A source policy rejected admission before a job was persisted."""

    code = "source_admission_blocked"

    def __init__(self, source: str) -> None:
        self.source = source
        super().__init__(f"new admissions are blocked for source {source!r}")


class StorageAuthorizationRequired(PermissionError):
    """A bulk mutation selected at least one producer-storage job."""


class SourceQueueFull(Exception):
    """The bounded OpenClaw lane has no admission slot."""


class SourcePolicy:
    """Runtime-reloadable per-source weights and enablement.

    The policy file is a JSON document replaced atomically (write temp +
    rename).  The broker checks it on every dispatch attempt and reloads when
    the file identity, mtime or size changes, so source/weight changes never
    requires a restart or a queue drain.  A missing or invalid file keeps the
    previously loaded policy (fail closed), so a bad write cannot disable the
    whole broker silently.

    Shape::

        {
          "version": 1,
          "sources": {
            "shutterstock-video": {"enabled": true, "weight": 1.0},
            "pilot-mainpc":      {"enabled": true, "weight": 3.0}
          }
        }
    """

    def __init__(self, path: str | Path, clock=time.time) -> None:
        self.path = Path(path)
        self.clock = clock
        self._lock = threading.RLock()
        self._signature: tuple[int, int, int] | None = None
        self._sources: dict[str, dict[str, Any]] = {}
        self._maintenance = False

    def _load_locked(self) -> None:
        try:
            stat = self.path.stat()
        except OSError:
            return  # keep previous policy; file not created yet
        signature = (stat.st_mtime_ns, stat.st_ino, stat.st_size)
        if signature == self._signature:
            return
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return  # atomic replace means this is only a transient partial read
        try:
            normalized = normalize_source_policy(raw)
        except SourcePolicyError:
            if self._signature is None:
                raise
            # A bad hot reload keeps the last known-good policy and cannot
            # terminate the dispatcher thread.
            self._signature = signature
            return
        self._sources = normalized
        self._maintenance = raw.get("maintenance", False)
        self._signature = signature

    def snapshot(self) -> dict[str, Any]:
        """Return the current effective policy for observability (no secrets)."""
        with self._lock:
            self._load_locked()
            return {
                "path": str(self.path),
                "maintenance": self._maintenance,
                "sources": {name: dict(entry) for name, entry in self._sources.items()},
            }

    def enabled_sources(self) -> frozenset[str]:
        with self._lock:
            self._load_locked()
            return frozenset(
                name for name, entry in self._sources.items() if entry["enabled"]
            )

    def weight(self, source: str) -> float | None:
        with self._lock:
            self._load_locked()
            entry = self._sources.get(source)
            return entry["weight"] if entry else None

    def admission_allowed(self, source: str) -> bool:
        """Deny unregistered sources and all new work in maintenance mode."""
        with self._lock:
            self._load_locked()
            entry = self._sources.get(source)
            return bool(entry is not None and not self._maintenance and entry["admission_allowed"])

    def storage_config(self, source: str) -> dict[str, Any]:
        """Return fail-closed producer-storage flags for one source."""
        with self._lock:
            self._load_locked()
            entry = self._sources.get(source)
            if entry is None:
                return {
                    "producer_storage_enabled": False,
                    "producer_storage_mode": "broker_temporary",
                    "ack_required": False,
                    "compaction_enabled": False,
                    "legacy_result_fallback": True,
                    "compaction_grace_seconds": 86400.0,
                    "quarantine_grace_seconds": 86400.0,
                    **RETENTION_DEFAULTS,
                }
            return {
                key: entry[key]
                for key in (
                    "producer_storage_enabled", "producer_storage_mode", "ack_required",
                    "compaction_enabled", "legacy_result_fallback",
                    "compaction_grace_seconds", "quarantine_grace_seconds",
                    *RETENTION_DEFAULTS,
                )
            }

    def _mutate_source(self, source: str | None, field: str, value: Any, expected_sha256: str | None = None) -> Any:
        """Serialize and durably atomically replace one source policy field."""
        with self._lock:
            try:
                with source_policy_write_lock(self.path):
                    raw_bytes = self.path.read_bytes()
                    if expected_sha256 is not None and hashlib.sha256(raw_bytes).hexdigest() != expected_sha256:
                        raise SourcePolicyError("policy checksum changed")
                    raw = json.loads(raw_bytes)
                    normalized = normalize_source_policy(raw)
                    if field == "__register__":
                        if source in normalized:
                            return normalized[source]
                        raw["sources"][source] = value
                        normalize_source_policy(raw)
                    elif source is None:
                        raw[field] = value
                    else:
                        if source not in normalized:
                            raise SourcePolicyError(f"source {source!r} is not configured")
                        raw["sources"][source][field] = value
                    temporary: str | None = None
                    try:
                        mode = self.path.stat().st_mode & 0o7777
                        descriptor, temporary = tempfile.mkstemp(
                            prefix=f".{self.path.name}.", suffix=".tmp", dir=self.path.parent,
                        )
                        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
                            json.dump(raw, handle, indent=2, sort_keys=True)
                            handle.write("\n")
                            handle.flush()
                            os.fsync(handle.fileno())
                        os.chmod(temporary, mode)
                        os.replace(temporary, self.path)
                        directory = os.open(self.path.parent, os.O_RDONLY)
                        try:
                            os.fsync(directory)
                        finally:
                            os.close(directory)
                    finally:
                        if temporary is not None and os.path.exists(temporary):
                            try:
                                os.unlink(temporary)
                            except OSError:
                                pass
            except SourcePolicyError:
                raise
            except (OSError, ValueError) as error:
                raise SourcePolicyError("policy is unavailable or invalid") from error
            self._signature = None
            self._load_locked()
            return value

    def register(self, source, weight=5):
        if not isinstance(source, str) or not source or len(source) > 160:
            raise ValueError("source must be a non-empty string of at most 160 characters")
        if isinstance(weight, bool) or not isinstance(weight, (int, float)) or not math.isfinite(weight) or weight <= 0:
            raise ValueError("weight must be a finite positive number")
        return self._mutate_source(source, "__register__", dict(enabled=True, admission_allowed=True, weight=weight))

    def set_weight(self, source: str, weight: Any) -> int:
        """Atomically update one configured source with a dashboard-safe weight."""
        if isinstance(weight, bool) or not isinstance(weight, int) or not 1 <= weight <= 10:
            raise SourcePolicyError("weight must be an integer from 1 through 10")
        return self._mutate_source(source, "weight", weight)

    def set_enabled(self, source: str, enabled: Any) -> bool:
        if not isinstance(enabled, bool):
            raise SourcePolicyError("enabled must be a boolean")
        return self._mutate_source(source, "enabled", enabled)

    def set_admission_allowed(self, source: str, allowed: Any) -> bool:
        if not isinstance(allowed, bool):
            raise SourcePolicyError("allowed must be a boolean")
        return self._mutate_source(source, "admission_allowed", allowed)

    def set_maintenance(self, enabled: Any, expected_sha256: str) -> bool:
        if not isinstance(enabled, bool):
            raise SourcePolicyError("maintenance must be a boolean")
        if not isinstance(expected_sha256, str) or re.fullmatch(r"[a-f0-9]{64}", expected_sha256) is None:
            raise SourcePolicyError("expected_sha256 must be a sha256 hex digest")
        return self._mutate_source(None, "maintenance", enabled, expected_sha256)


class Broker:
    """One-resource scheduler with source-local heads and time-weighted batches."""
    def __init__(self, database: str | Path, ollama, wol, clock=time.time,
                 lease_seconds=60, *,
                 wal_autocheckpoint_pages=DEFAULT_WAL_AUTOCHECKPOINT_PAGES,
                 journal_size_limit_bytes=DEFAULT_JOURNAL_SIZE_LIMIT_BYTES,
                 wal_budget_bytes=DEFAULT_WAL_BUDGET_BYTES,
                 checkpoint_interval_seconds=DEFAULT_CHECKPOINT_INTERVAL_SECONDS,
                 min_free_space_bytes=DEFAULT_MIN_FREE_SPACE_BYTES,
                 source_policy: SourcePolicy | None = None, whisper_executor=None,
                 asr_release_on_llm_demand=False, nextcloud_priority=None, llamacpp_executor=None):
        # The retired external-priority argument is intentionally ignored.
        self.ollama, self.wol, self.clock, self.lease_seconds = ollama, wol, clock, lease_seconds
        self.whisper_executor = whisper_executor
        self.llamacpp_executor = llamacpp_executor
        self.strata = None
        self._asr_ready_after = 0.0
        self._strata_ready_after = 0.0
        self._idle_fence_probe_after = 0.0
        self.asr_release_on_llm_demand = bool(asr_release_on_llm_demand)
        self._asr_release_retry_after = 0.0
        self.database = str(database)
        self.db = sqlite3.connect(self.database, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.bodies = BodyStore(self.database)
        self.lock = threading.RLock()
        self.completed = threading.Condition(self.lock)
        self._dispatcher = None
        self._health_cache = {
            "status": "starting", "resource": "mainpc-gpu", "queue_depth": 0,
            "active_job_id": None, "timestamp": self.clock(),
        }
        self._loaded_models_cache: list[dict[str, Any]] = []
        self._dashboard_cache: dict[bool, dict[str, Any]] = {}
        self._dashboard_instance = uuid.uuid4().hex
        self._metrics_cache: dict[str, Any] = {
            "resource": "mainpc-gpu", "queue_depth": 0, "active": None,
        }
        # Kept as an inert compatibility attribute for observer users of older
        # releases.  Policy scheduling is now time-budgeted rather than
        # dispatch-count weighted round-robin.
        self._weight_accumulator: dict[str, float] = {}
        # A cycle is deliberately process-local.  Queue durability and lease
        # recovery stay in SQLite; a restart simply begins a fresh fair
        # 60-minute allocation from the durable ready queue.
        self._time_cycle: dict[str, Any] | None = None
        self._model_batches: dict[str, dict[str, Any]] = {}
        self._duration_estimates: dict[tuple[str, str], float] = {}
        # Account attempts independently; completion order need not match claim order.
        self._active_time_batches: dict[str, dict[str, Any]] = {}
        # Immutable copy written under the lock for the lock-free forecast.
        self._scheduler_snapshot: dict[str, Any] | None = None
        self._forecast_publication_pending = False
        self.source_policy = source_policy
        self.wal_autocheckpoint_pages = int(wal_autocheckpoint_pages)
        self.journal_size_limit_bytes = int(journal_size_limit_bytes)
        self._init_db()
        with self.db:
            self.db.execute("CREATE TABLE IF NOT EXISTS queue_control (id INTEGER PRIMARY KEY CHECK(id=1), paused INTEGER NOT NULL)")
            self.db.execute("INSERT OR IGNORE INTO queue_control(id,paused) VALUES(1,0)")
            self.db.execute("CREATE TABLE IF NOT EXISTS gpu_executor_fences "
                            "(resource TEXT PRIMARY KEY, request_id TEXT NOT NULL, job_id TEXT NOT NULL)")
            self.db.execute("CREATE TABLE IF NOT EXISTS asr_receipts "
                            "(job_id TEXT PRIMARY KEY, acknowledged_at REAL NOT NULL, external_id TEXT)")
            if 'external_id' not in {row[1] for row in self.db.execute('PRAGMA table_info(asr_receipts)')}:
                self.db.execute('ALTER TABLE asr_receipts ADD COLUMN external_id TEXT')
            self.db.execute("UPDATE asr_receipts SET external_id=COALESCE("
                            "(SELECT external_id FROM jobs WHERE id=asr_receipts.job_id),"
                            "(SELECT external_id FROM job_retention_tombstones WHERE job_id=asr_receipts.job_id)) "
                            "WHERE external_id IS NULL")
            self.db.execute('CREATE UNIQUE INDEX IF NOT EXISTS asr_receipt_external_id ON asr_receipts(external_id) WHERE external_id IS NOT NULL')
        self._gpu_fence = self.executor_fence()
        self.storage = StorageManager(
            self.db, self.database, self.lock, self.clock, self._audit,
            lambda: self.source_policy,
            wal_autocheckpoint_pages=self.wal_autocheckpoint_pages,
            journal_size_limit_bytes=self.journal_size_limit_bytes,
            wal_budget_bytes=int(wal_budget_bytes),
            checkpoint_interval_seconds=float(checkpoint_interval_seconds),
            min_free_space_bytes=int(min_free_space_bytes),
            bodies=self.bodies,
        )
        self.recover()
        self._restore_model_batches()
        self._publish_scheduler_snapshot()
        self.storage.reconcile()
        with self.lock:
            self._refresh_health_cache_locked()

    def use_source_policy(self, policy: SourcePolicy | None) -> None:
        """Install the shared hot-reload policy used by HTTP admissions."""
        self.source_policy = policy

    def audit_source_control(
        self, event_type: str, source: str, metadata: dict[str, Any]
    ) -> None:
        """Persist payload-free evidence of a successful source policy change."""
        with self.lock, self.db:
            self._audit(
                event_type, source=source, reason="runtime source policy changed",
                metadata=metadata,
            )

    def _refresh_health_cache_locked(self) -> None:
        queued = self.db.execute("SELECT count(*) FROM jobs WHERE state='queued'").fetchone()[0]
        active = self.db.execute(
            "SELECT id FROM jobs WHERE state IN ('running','cancel_requested') LIMIT 1"
        ).fetchone()
        self._health_cache = {
            "status": "busy" if active else "ready",
            "resource": "mainpc-gpu",
            "queue_depth": queued,
            "active_job_id": active["id"] if active else None,
            "timestamp": self.clock(),
        }

    def _init_db(self):
        # Takes effect only while the file is still empty; lets rotation return space.
        self.db.execute("PRAGMA auto_vacuum=INCREMENTAL")
        with self.db:
            self.db.execute("PRAGMA journal_mode=WAL")
            jobs_schema = """CREATE TABLE jobs (
                id TEXT PRIMARY KEY, profile TEXT NOT NULL, kind TEXT NOT NULL,
                source TEXT NOT NULL,
                payload TEXT NOT NULL, state TEXT NOT NULL, created REAL NOT NULL,
                started REAL, finished REAL, lease_until REAL, error TEXT,
                switch_reason TEXT, result_json TEXT,
                source_item_id TEXT, external_id TEXT, queued_at REAL,
                attempt_count INTEGER NOT NULL DEFAULT 0,
                retry_count INTEGER NOT NULL DEFAULT 0,
                requeue_count INTEGER NOT NULL DEFAULT 0)"""
            self.db.execute(jobs_schema.replace(
                "CREATE TABLE jobs", "CREATE TABLE IF NOT EXISTS jobs", 1
            ))
            self.db.execute("""CREATE TABLE IF NOT EXISTS source_schedules (
                source TEXT PRIMARY KEY, next_allowed REAL NOT NULL)""")
            # Compatible with databases created by the first isolated MVP.
            columns = {row[1] for row in self.db.execute("PRAGMA table_info(jobs)")}
            if "source" not in columns:
                self.db.execute("ALTER TABLE jobs ADD COLUMN source TEXT NOT NULL DEFAULT 'legacy'")
            if "result_json" not in columns:
                self.db.execute("ALTER TABLE jobs ADD COLUMN result_json TEXT")
            if "source_item_id" not in columns:
                self.db.execute("ALTER TABLE jobs ADD COLUMN source_item_id TEXT")
            if "external_id" not in columns:
                self.db.execute("ALTER TABLE jobs ADD COLUMN external_id TEXT")
            if "queued_at" not in columns:
                self.db.execute("ALTER TABLE jobs ADD COLUMN queued_at REAL")
            if "attempt_count" not in columns:
                self.db.execute(
                    "ALTER TABLE jobs ADD COLUMN attempt_count INTEGER NOT NULL DEFAULT 0"
                )
            if "retry_count" not in columns:
                self.db.execute(
                    "ALTER TABLE jobs ADD COLUMN retry_count INTEGER NOT NULL DEFAULT 0"
                )
            if "requeue_count" not in columns:
                self.db.execute(
                    "ALTER TABLE jobs ADD COLUMN requeue_count INTEGER NOT NULL DEFAULT 0"
                )
            # The one-time index build belongs to migration.  On every later
            # startup this partial index proves there are no legacy NULLs
            # without scanning payload-heavy rows.
            self.db.execute(
                "CREATE INDEX IF NOT EXISTS jobs_missing_queued_at "
                "ON jobs(id) WHERE queued_at IS NULL"
            )
            self.db.execute("UPDATE jobs SET queued_at=created WHERE queued_at IS NULL")
            self._retire_priority_column()
            # Source-local metadata, unrelated to retired global priority.
            # Existing rows remain historical; identities and queue ages survive.
            if "nextcloud_priority" not in columns:
                self.db.execute(
                    "ALTER TABLE jobs ADD COLUMN nextcloud_priority "
                    "TEXT NOT NULL DEFAULT 'historical'"
                )
            migrate_storage_schema(
                self.db,
                wal_autocheckpoint_pages=self.wal_autocheckpoint_pages,
                journal_size_limit_bytes=self.journal_size_limit_bytes,
            )
            self.db.execute("""CREATE TABLE IF NOT EXISTS job_attempts (
                job_id TEXT NOT NULL,
                attempt_no INTEGER NOT NULL,
                source TEXT NOT NULL,
                queued_at REAL,
                selected_at REAL NOT NULL,
                started REAL,
                lease_until REAL,
                finished REAL,
                outcome TEXT,
                error TEXT,
                scheduler_mode TEXT NOT NULL,
                selection_reason TEXT NOT NULL,
                policy_json TEXT,
                PRIMARY KEY(job_id, attempt_no))""")
            self.db.execute(
                "CREATE INDEX IF NOT EXISTS audit_events_job ON audit_events(job_id,sequence)"
            )
            self.db.execute(
                "CREATE INDEX IF NOT EXISTS audit_events_source_time "
                "ON audit_events(source,occurred,event_type)"
            )
            self.db.execute(
                "CREATE INDEX IF NOT EXISTS jobs_source_state ON jobs(source,state,created)"
            )
            self.db.execute(
                "CREATE INDEX IF NOT EXISTS jobs_state_started "
                "ON jobs(state,started,created,id)"
            )
            # Dashboard source discovery and retry totals must stay index-only
            # on payload-heavy production queues.
            self.db.execute(
                "CREATE INDEX IF NOT EXISTS jobs_state_source ON jobs(state,source)"
            )
            self.db.execute(
                "CREATE INDEX IF NOT EXISTS jobs_source_state_retry "
                "ON jobs(source,state,retry_count)"
            )
            # Additive covering aggregates and bounded forecast seeks.
            for name, predicate in (("all", ""), ("public", " WHERE " + PUBLIC_JOB_PREDICATE)):
                self.db.execute(
                    f"CREATE INDEX IF NOT EXISTS jobs_observer_{name} "
                    "ON jobs(source,state,retry_count,lease_until)" + predicate)
            self.db.execute(
                "CREATE INDEX IF NOT EXISTS audit_observer_windows "
                "ON audit_events(source,event_type,occurred,producer_storage)")
            self.db.execute(
                "CREATE INDEX IF NOT EXISTS audit_scheduler_turns "
                "ON audit_events(source,sequence DESC) WHERE event_type='scheduler.selected'")
            self.db.execute(
                "CREATE INDEX IF NOT EXISTS jobs_observer_heads ON jobs(source,"
                "CASE WHEN source='nextcloud' AND nextcloud_priority='new_upload' THEN 0 ELSE 1 END,"
                "queued_at,id) WHERE state='queued'")
            self.db.execute(
                "CREATE INDEX IF NOT EXISTS jobs_observer_fifo "
                "ON jobs(source,queued_at,id) WHERE state='queued'")
            for name, order in (("heads", "CASE WHEN source='nextcloud' AND nextcloud_priority='new_upload' THEN 0 ELSE 1 END,"), ("fifo", "")):
                self.db.execute(
                    f"CREATE INDEX IF NOT EXISTS jobs_observer_public_{name} "
                    f"ON jobs(source,{order}queued_at,id) WHERE state='queued' AND " + PUBLIC_JOB_PREDICATE)
            # Enumerate model/profile lanes from compact index entries, then
            # fetch only a forecast-sized prefix of each. No backlog payload
            # scan; private rows cannot force public reads through a backlog.
            for name, public in (("all", ""), ("public", " AND " + PUBLIC_JOB_PREDICATE)):
                self.db.execute(
                    f"CREATE INDEX IF NOT EXISTS jobs_model_heads_{name} ON jobs("
                    f"source,profile,{QUEUED_MODEL_SQL},{SOURCE_PRIORITY_SQL},queued_at,id) "
                    "WHERE state='queued'" + public)
            # Candidate selection/forecast must not visit queued payload rows.
            self.db.execute(
                "CREATE INDEX IF NOT EXISTS jobs_queued_candidates "
                "ON jobs(state,source,queued_at,id,profile,created,attempt_count)"
            )
            # History is globally newest-first across all terminal states.  Keep
            # its ordering keys first so SQLite can stop at LIMIT without a
            # temporary sort; the remaining projected columns make it covering.
            self.db.execute(
                "CREATE INDEX IF NOT EXISTS jobs_terminal_history_v3 "
                "ON jobs(finished DESC,id DESC,state,source,profile,created,started,attempt_count,retry_count)"
            )
            self.db.execute(
                "CREATE INDEX IF NOT EXISTS jobs_source_item "
                "ON jobs(source,source_item_id)"
            )
            self.db.execute(
                "CREATE INDEX IF NOT EXISTS jobs_external_id ON jobs(external_id)"
            )
            self.db.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS jobs_olya_vision_external "
                "ON jobs(source,external_id) WHERE source='olya-vision' "
                "AND external_id IS NOT NULL"
            )
            self.db.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS jobs_olya_decision_external "
                "ON jobs(source,external_id) WHERE source='olya-decision' "
                "AND external_id IS NOT NULL"
            )
            self.db.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS jobs_syncopia_memory_external "
                "ON jobs(source,external_id) WHERE source='syncopia-telegram-memory' "
                "AND external_id IS NOT NULL"
            )
            # Existing ordinary source='openclaw' rows may reuse external_id.
            # The broker lock serializes new idempotent admissions; do not impose
            # a retroactive uniqueness constraint on durable legacy history.

            self.db.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS jobs_nextcloud_external "
                "ON jobs(source,external_id) WHERE source='nextcloud' "
                "AND external_id IS NOT NULL"
            )

    def _retire_priority_column(self) -> None:
        """Remove a legacy priority column only when new inserts need it gone.

        Current deployed schemas have a default and can retain an inert historic
        column without runtime reads or writes.  Very old NOT NULL/no-default
        schemas are rebuilt once, transactionally, so new jobs have no hidden
        priority value while all durable rows are preserved.
        """
        columns = list(self.db.execute("PRAGMA table_info(jobs)"))
        priority = next((row for row in columns if row[1] == "priority"), None)
        if priority is None or priority[4] is not None or not priority[3]:
            return
        for index in list(self.db.execute("PRAGMA index_list(jobs)")):
            name = index[1]
            quoted_name = '"' + name.replace('"', '""') + '"'
            if any(column[2] == "priority" for column in self.db.execute(f"PRAGMA index_info({quoted_name})")):
                self.db.execute(f"DROP INDEX {quoted_name}")
        try:
            self.db.execute("ALTER TABLE jobs DROP COLUMN priority")
            return
        except sqlite3.OperationalError:
            pass
        names = [row[1] for row in columns if row[1] != "priority"]
        self.db.execute("ALTER TABLE jobs RENAME TO jobs_with_legacy_priority")
        schema = """CREATE TABLE jobs (
            id TEXT PRIMARY KEY, profile TEXT NOT NULL, kind TEXT NOT NULL,
            source TEXT NOT NULL, payload TEXT NOT NULL, state TEXT NOT NULL,
            created REAL NOT NULL, started REAL, finished REAL, lease_until REAL,
            error TEXT, switch_reason TEXT, result_json TEXT, source_item_id TEXT,
            external_id TEXT, queued_at REAL, attempt_count INTEGER NOT NULL DEFAULT 0,
            retry_count INTEGER NOT NULL DEFAULT 0, requeue_count INTEGER NOT NULL DEFAULT 0)"""
        self.db.execute(schema)
        joined = ",".join(names)
        self.db.execute(f"INSERT INTO jobs ({joined}) SELECT {joined} FROM jobs_with_legacy_priority")
        self.db.execute("DROP TABLE jobs_with_legacy_priority")

    def _audit(
        self,
        event_type: str,
        *,
        job_id: str | None = None,
        source: str | None = None,
        attempt_no: int | None = None,
        from_state: str | None = None,
        to_state: str | None = None,
        reason: str | None = None,
        metadata: dict[str, Any] | None = None,
        occurred: float | None = None,
    ) -> None:
        timestamp = self.clock() if occurred is None else occurred
        safe_metadata = metadata or {}
        producer_storage = int(
            job_id is not None
            and self.db.execute(
                f"SELECT 1 FROM jobs WHERE id=? AND {PRODUCER_STORAGE_JOB_PREDICATE}",
                (job_id,),
            ).fetchone() is not None
        )
        self.db.execute(
            "INSERT INTO audit_events(occurred,event_type,job_id,source,attempt_no,"
            "from_state,to_state,reason,metadata_json,producer_storage) "
            "VALUES(?,?,?,?,?,?,?,?,?,?)",
            (timestamp, event_type, job_id, source, attempt_no, from_state,
             to_state, reason, json.dumps(safe_metadata, sort_keys=True),
             producer_storage),
        )
        # Deliberately omit payload, result, correlation values and error text.
        LOGGER.info(json.dumps({
            "event": event_type,
            "timestamp": timestamp,
            "job_id": job_id,
            "source": source,
            "attempt": attempt_no,
            "from_state": from_state,
            "to_state": to_state,
        }, sort_keys=True))

    def recover(self):
        # The remote outcome of an expired lease is ambiguous.  Do not submit it
        # again automatically: failure releases the scheduler while preserving
        # a durable request for an explicit, audited retry.
        now = self.clock()
        with self.lock, self._claim_transaction():
            expired = list(self.db.execute(
                "SELECT id,source,state,attempt_count FROM jobs "
                "WHERE state IN ('running','cancel_requested') "
                "AND (lease_until IS NULL OR lease_until < ?)",
                (now,),
            ))
            for row in expired:
                attempt_no = row["attempt_count"] or None
                self._complete_time_batch(row["id"], now)
                if attempt_no is not None:
                    self.db.execute(
                        "UPDATE job_attempts SET finished=?,outcome='lease_expired' "
                        "WHERE job_id=? AND attempt_no=? AND finished IS NULL",
                        (now, row["id"], attempt_no),
                    )
                self._audit(
                    "lease.expired", job_id=row["id"], source=row["source"],
                    attempt_no=attempt_no, from_state=row["state"],
                    reason="expired lease; remote outcome is unknown", occurred=now,
                )
                self.db.execute(
                    "UPDATE jobs SET state='failed',finished=?,lease_until=NULL,"
                    "error='lease expired; remote outcome unknown; explicit retry required' "
                    "WHERE id=?",
                    (now, row["id"]),
                )
                self.storage.record_terminal_retention(
                    row["id"], row["source"], "failed", now,
                )
                self._audit(
                    "job.failed", job_id=row["id"], source=row["source"],
                    attempt_no=attempt_no, from_state=row["state"],
                    to_state="failed", reason="expired lease recovery is fail-closed", occurred=now,
                )
            if expired:
                self._refresh_health_cache_locked()
            self.completed.notify_all()

    @staticmethod
    def _target_profile(name, payload):
        return replace(PROFILES[name], model=payload.get("model", PROFILES[name].model))

    def _validate_model_options(self, name, payload):
        model = payload.get("model", PROFILES[name].model)
        if not isinstance(model, str) or not model.strip() or len(model) > 256:
            raise ValueError("model must be a non-empty bounded id")
        options = payload.get("options", {})
        if not isinstance(options, dict):
            raise ValueError("options must be an object")
        known = [p.max_context for p in PROFILES.values() if p.model == model and p.max_context]
        limit = max(known) if known else None
        if limit is None:
            try:
                metadata = self.ollama.show(model, timeout_seconds=5).get("model_info", {})
            except (AttributeError, OSError, RuntimeError, ValueError) as exc:
                raise ValueError(f"physical context limit unavailable for model {model}") from exc
            if not isinstance(metadata, dict):
                raise ValueError(f"physical context limit unavailable for model {model}")
            limits = [v for k, v in metadata.items() if k.endswith(".context_length") and type(v) is int and v > 0]
            if not limits:
                raise ValueError(f"physical context limit unavailable for model {model}")
            limit = min(limits)
        defaults = {"num_ctx": PROFILES[name].default_context or PROFILES[name].max_context,
                    "num_predict": PROFILES[name].max_output}
        for field in ("num_ctx", "num_predict"):
            value = options.get(field, defaults[field])
            if field in options and (type(value) is not int or value <= 0):
                raise ValueError(f"{field} must be a positive integer")
            if value is not None and value > limit:
                raise ValueError(f"requested {field}={value} exceeds physical limit {limit} for model {model}")

    def submit(self, profile: str, kind: str, payload: dict, source: str | None = None,
               source_item_id: str | None = None,
               external_id: str | None = None,
               producer_storage: dict[str, Any] | None = None,
               model: str | None = None, options: dict | None = None, weight=None,
               nextcloud_priority: str | None = None) -> dict:
        if profile not in PROFILES:
            raise ValueError("unknown profile")
        if kind not in {"chat", "generate", "transcribe"}:
            raise ValueError("kind must be chat, generate or transcribe")
        if (kind == "transcribe" and profile not in VOICE_PROFILE_NAMES) or profile == ASR_PROFILE or source == ASR_PROFILE:
            if (kind != "transcribe" or profile != ASR_PROFILE
                    or (source or profile) != ASR_PROFILE or producer_storage is not None
                    or self.whisper_executor is None or not external_id):
                raise ValueError("ASR requires configured executor, dedicated profile and idempotency key")
            payload = validate_asr_payload(payload)
        source = source or profile
        nextcloud_priority = self._nextcloud_priority(source, nextcloud_priority)
        if kind == "transcribe" and (model is not None or options is not None):
            raise ValueError("transcription uses its dedicated executor contract")
        if not isinstance(payload, dict):
            raise ValueError("payload must be an object")
        if BODY_MARK in payload:
            raise ValueError(f"payload field {BODY_MARK} is reserved")
        payload = deepcopy(payload)
        legacy_payload = deepcopy(payload)
        if profile in syncopia_summary.MODELS:
            # Fail closed on model/mode/budget before generic metadata fallback.
            syncopia_summary.normalize_request(legacy_payload, profile, model, options)
        requested_model = model if model is not None else payload.get("model")
        if model is not None:
            payload["model"] = model
        if options is not None:
            if not isinstance(options, dict):
                raise ValueError("options must be an object")
            payload["options"] = {**payload.get("options", {}), **options}
        if source == llamacpp.SOURCE or profile == llamacpp.PROFILE:
            if (source != llamacpp.SOURCE or profile != llamacpp.PROFILE or kind != "generate"
                    or producer_storage is not None or not external_id or not source_item_id
                    or self.llamacpp_executor is None):
                raise ValueError("llama.cpp requires configured executor, dedicated source/profile and correlation IDs")
            payload = llamacpp.normalize(payload)
        if kind != "transcribe" and profile not in {llamacpp.PROFILE, llamacpp_chat.PROFILE}:
            self._validate_model_options(profile, payload)
        # Keep synchronous adapter contracts, while /v1/jobs runtime overrides
        # are applied after their schema/media validation.
        if model is not None or options is not None:
            if profile not in OPENCLAW_EXECUTOR_PROFILE_NAMES | EVALUATION_PROFILE_NAMES | NIGHTLY_PROFILE_NAMES and profile != "interactive" and profile != "cron":
                payload = legacy_payload
                if options is not None:
                    adapter_options = {k: v for k, v in options.items() if k not in {"num_ctx", "num_predict"}}
                    if adapter_options:
                        payload["options"] = {**payload.get("options", {}), **adapter_options}
        if source == "local-voice" or profile in VOICE_PROFILE_NAMES:
            if source != "local-voice" or profile not in VOICE_PROFILE_NAMES or kind != "transcribe":
                raise ValueError("voice requires local-voice source, voice profile and transcribe kind")
            if profile in {voice.voice_cpu.PROFILE, voice.diarization.PROFILE} and (not external_id or not source_item_id):
                raise ValueError("CPU/diarization voice requires durable correlation IDs")
            payload = voice.validate(payload, profile)
        if profile == syncopia_daily.PROFILE:
            if source != syncopia_daily.SOURCE or kind != "chat":
                raise ValueError("daily capacity requires its protected source/profile and chat")
            if not external_id or not source_item_id or producer_storage is None:
                raise ValueError("daily capacity requires correlation IDs and producer_storage")
            payload = syncopia_daily.normalize_request(payload)
        if source == nightly_eval.SOURCE or profile in NIGHTLY_PROFILE_NAMES:
            if (source != nightly_eval.SOURCE or profile not in NIGHTLY_PROFILE_NAMES
                    or kind != "chat" or producer_storage is not None):
                raise ValueError("nightly requires dedicated source/profile and inline chat")
            if not external_id or not source_item_id:
                raise ValueError("nightly requires durable external_id and source_item_id")
            payload = nightly_eval.normalize_request(payload, profile)
        if source == "pilot-mainpc" and profile not in EVALUATION_PROFILE_NAMES:
            raise ValueError("pilot-mainpc requires a dedicated evaluation profile")
        if profile in EVALUATION_PROFILE_NAMES:
            if source != "pilot-mainpc" or kind != "chat" or producer_storage is not None:
                raise ValueError("Evaluation requires source pilot-mainpc and inline chat")
            payload = normalize_evaluation_request(payload, profile)
        if source in NEXTCLOUD_SOURCES or profile in NEXTCLOUD_PROFILES:
            if source not in NEXTCLOUD_SOURCES or profile not in NEXTCLOUD_PROFILES or kind != "generate":
                raise ValueError("Nextcloud requires its dedicated source/profile and generate")
            if not external_id or not source_item_id:
                raise ValueError("Nextcloud requires external_id and source_item_id")
            if profile == "nextcloud-verify-gemma26":
                if (not isinstance(external_id, str) or re.fullmatch(r"[A-Za-z0-9_.:/-]{1,160}", external_id) is None
                    or not isinstance(source_item_id, str) or re.fullmatch(r"[0-9]{1,128}", source_item_id) is None):
                    raise ValueError("Gemma26 requires bounded exact correlation/file identities")
            payload = validate_nextcloud_payload(payload, profile)
        if profile == llamacpp_chat.PROFILE:
            if (source != "openclaw" or kind != "chat" or producer_storage is not None
                    or self.llamacpp_executor is None
                    or not getattr(self.llamacpp_executor, "chat_enabled", False)):
                raise ValueError("Inkling chat requires enabled executor, source openclaw and kind chat")
            payload = llamacpp_chat.normalize(payload)
        if (source == "openclaw" or profile in OPENCLAW_EXECUTOR_PROFILE_NAMES) and kind != "chat":
            raise ValueError("OpenClaw profile requires source openclaw and kind chat")
        if source == "openclaw" or profile in OPENCLAW_EXECUTOR_PROFILE_NAMES:
            if producer_storage is not None or not isinstance(payload, dict):
                raise ValueError("OpenClaw requires inline chat payload")
            payload = normalize_openclaw_request({**payload, "model": payload.get("model", PROFILES[profile].model)}, profile_override=self._target_profile(profile, payload))
        if profile == "shutterstock-canary":
            if source != profile:
                raise ValueError("shutterstock-canary must use its dedicated source")
            try:
                payload = validate_shutterstock_canary_payload(payload)
            except CompatibilityError as exc:
                raise ValueError(str(exc)) from exc
        if profile == "shutterstock-video":
            if source != profile:
                raise ValueError("shutterstock-video must use its dedicated source")
            try:
                payload = validate_shutterstock_video_payload(payload)
            except CompatibilityError as exc:
                raise ValueError(str(exc)) from exc
        if profile in {"olya-vision-gemma", "olya-vision-qwen", "olya-vision-qwen4"}:
            if source != "olya-vision":
                raise ValueError("Olya vision profiles must use their dedicated source")
            try:
                _, payload = validate_olya_vision_payload({
                    **payload,
                    "model": PROFILES[profile].model,
                })
            except CompatibilityError as exc:
                raise ValueError(str(exc)) from exc
        if profile in {"olya-decision-qwen38", "olya-decision-qwen4"}:
            if source != "olya-decision":
                raise ValueError("Olya decision profile must use its dedicated source")
            try:
                payload = validate_olya_decision_payload({
                    **payload,
                    "model": PROFILES[profile].model,
                })
            except CompatibilityError as exc:
                raise ValueError(str(exc)) from exc
        if profile in syncopia_summary.MODELS:
            payload = syncopia_summary.prepare(
                profile, source, kind, legacy_payload, model, options,
                external_id, source_item_id, producer_storage)
        if profile in {"syncopia-memory-qwen38", "syncopia-memory-qwen4"}:
            if source != "syncopia-telegram-memory":
                raise ValueError("Syncopia memory profile must use its dedicated source")
            try:
                payload = validate_syncopia_memory_payload({
                    **payload,
                    "model": PROFILES[profile].model,
                    "tools": [],
                    "stream": False,
                })
            except CompatibilityError as exc:
                raise ValueError(str(exc)) from exc
        if profile in UNCENSORED_EVAL_PROFILES:
            if source != "uncensored-eval":
                raise ValueError("uncensored evaluation profiles must use source uncensored-eval")
            try:
                payload = validate_uncensored_eval_payload(payload)
            except CompatibilityError as exc:
                raise ValueError(str(exc)) from exc
        if requested_model is not None and requested_model != PROFILES[profile].model:
            payload["model"] = requested_model
        if options is not None:
            payload["options"] = {**payload.get("options", {}), **options}
        if profile == llamacpp.PROFILE:
            payload = llamacpp.normalize(payload)  # recheck merged runtime overrides
        if profile == llamacpp_chat.PROFILE:
            payload = llamacpp_chat.normalize(payload)
        source_item_id = self._correlation_value("source_item_id", source_item_id)
        external_id = self._correlation_value("external_id", external_id)
        if self.source_policy is not None and source not in self.source_policy.snapshot()["sources"]:
            self.source_policy.register(source, 5 if weight is None else weight)
        job_id, now = str(uuid.uuid4()), self.clock()
        with self.lock, self.db:
            existing = None
            existing_has_producer_storage = False
            if external_id is not None:
                existing = self.db.execute(
                    "SELECT * FROM jobs WHERE source=? AND external_id=? "
                    "ORDER BY created DESC,id DESC LIMIT 1",
                    (source, external_id),
                ).fetchone()
                if existing is None:
                    tombstone = self.db.execute(
                        "SELECT * FROM job_retention_tombstones "
                        "WHERE source=? AND external_id=?",
                        (source, external_id),
                    ).fetchone()
                    tombstone_is_idempotent = tombstone is not None and (
                        source in {"olya-vision", "olya-decision", "syncopia-telegram-memory", "openclaw", "nextcloud", "pilot-mainpc", "local-voice", llamacpp.SOURCE, nightly_eval.SOURCE, ASR_PROFILE}
                        or producer_storage is not None
                        or tombstone["producer_attempt_id"] is not None
                    )
                    if tombstone_is_idempotent:
                        input_hash = content_evidence(payload)[0]
                        if (
                            tombstone["profile"] != profile
                            or tombstone["kind"] != kind
                            or tombstone["input_hash"] != input_hash
                            or (
                                producer_storage is not None
                                and tombstone["producer_attempt_id"]
                                != producer_storage.get("producer_attempt_id")
                            )
                        ):
                            raise ValueError(
                                "retained idempotency conflict for expired correlation"
                            )
                        raise ValueError(
                            "job retention expired; recover the durable producer artifact"
                        )
                if existing is not None:
                    # Native summaries share the memory source, not its legacy
                    # permissive correlation semantics. Protect both directions
                    # of a collision with an old/default-model job.
                    if profile in syncopia_summary.MODELS or existing["profile"] in syncopia_summary.MODELS:
                        if (existing["profile"] != profile or existing["kind"] != kind
                                or existing["source_item_id"] != source_item_id
                                or content_evidence(payload) != (existing["input_hash"], existing["input_bytes"])):
                            raise ValueError("summary v1 idempotency identity conflict")
                    existing_has_producer_storage = (
                        existing["producer_attempt_id"] is not None
                        or existing["input_storage_mode"] != "broker_temporary"
                        or existing["result_storage_mode"] != "broker_temporary"
                    )
                    if (
                        source in {"olya-vision", "olya-decision", "syncopia-telegram-memory", "openclaw", "nextcloud", "pilot-mainpc", "local-voice", llamacpp.SOURCE, nightly_eval.SOURCE, ASR_PROFILE}
                        or producer_storage is not None
                        or existing_has_producer_storage
                    ):
                        if (producer_storage is not None) != existing_has_producer_storage:
                            raise ValueError(
                                "producer storage idempotency conflict for existing correlation"
                            )
                        if producer_storage is not None:
                            storage_fields = self.storage.prepare_admission(
                                source, payload, producer_storage, persisted=existing,
                            )
                            checks = {
                                "profile": profile,
                                "kind": kind,
                                "producer_attempt_id": storage_fields["producer_attempt_id"],
                                "input_ref": storage_fields["input_ref"],
                                "input_hash": storage_fields["input_hash"],
                                "input_bytes": storage_fields["input_bytes"],
                                "input_storage_mode": storage_fields["input_storage_mode"],
                                "result_storage_mode": storage_fields["result_storage_mode"],
                                "artifact_schema_version": storage_fields["artifact_schema_version"],
                            }
                            if any(existing[key] != value for key, value in checks.items()):
                                raise ValueError(
                                    "producer storage idempotency conflict for existing correlation"
                                )
                        if source in {"openclaw", "nextcloud", "pilot-mainpc", "local-voice", llamacpp.SOURCE, nightly_eval.SOURCE, ASR_PROFILE} and (
                            existing["profile"] != profile or existing["kind"] != kind
                            or existing["input_hash"] != content_evidence(payload)[0]
                        ):
                            raise ValueError("idempotency key was used for another request")
                        if source in {"nextcloud", "pilot-mainpc", "local-voice", llamacpp.SOURCE, nightly_eval.SOURCE} and existing["source_item_id"] != source_item_id:
                            raise ValueError("source correlation item conflict")
                        if source == "nextcloud":
                            self._promote_nextcloud_locked(existing, nextcloud_priority)
                        return self.status(existing["id"])
            if profile in syncopia_summary.MODELS:
                # Existing exact receipts returned above. Only new admissions
                # depend on live metadata; dispatch still revalidates it too.
                syncopia_summary.persisted_contract(self.ollama, profile, payload)
            if source == nightly_eval.SOURCE:
                entry = (self.source_policy.snapshot()["sources"].get(source)
                         if self.source_policy is not None else None)
                if not entry or not entry["enabled"] or not entry["admission_allowed"]:
                    raise SourceAdmissionBlocked(source)
            if source == "pilot-mainpc":
                from .evaluation import PILOT_MAX_ACTIVE_INPUT_BYTES
                entry = (self.source_policy.snapshot()["sources"].get(source)
                         if self.source_policy is not None else None)
                if not entry or not entry["enabled"] or not entry["admission_allowed"]:
                    raise SourceAdmissionBlocked(source)
                outstanding = self.db.execute(
                    "SELECT coalesce(sum(input_bytes),0) FROM jobs WHERE source='pilot-mainpc' "
                    "AND state IN ('queued','running','cancel_requested')"
                ).fetchone()[0]
                if outstanding + content_evidence(payload)[1] > PILOT_MAX_ACTIVE_INPUT_BYTES:
                    raise SourceQueueFull("pilot-mainpc budget: 512 MiB active normalized payload")
            if source == "nextcloud":
                if self.source_policy is None or source not in self.source_policy.snapshot()["sources"]:
                    raise SourceAdmissionBlocked(source)
                if profile in {"nextcloud-eval-qwen", "nextcloud-verify-gemma26", QWEN64_PROFILE}:
                    outstanding = self.db.execute(
                        "SELECT coalesce(sum(input_bytes),0) FROM jobs WHERE source='nextcloud' "
                        "AND state IN ('queued','running','cancel_requested')"
                    ).fetchone()[0]
                    if outstanding + content_evidence(payload)[1] > 256 * 1024**2:
                        raise SourceQueueFull("nextcloud evaluation budget: 256 MiB active normalized payload")
            storage_fields = self.storage.prepare_admission(source, payload, producer_storage)
            if self.source_policy is not None and not self.source_policy.admission_allowed(source):
                self._audit(
                    "admission.rejected", source=source,
                    reason="source admission policy blocked new jobs", occurred=now,
                    metadata={
                        "code": SourceAdmissionBlocked.code,
                        "profile": profile,
                        "kind": kind,
                    },
                )
                # Rejection itself is durable observability, despite aborting admission.
                self.db.commit()
                raise SourceAdmissionBlocked(source)
            self.db.execute(
                "INSERT INTO jobs(id,profile,kind,source,payload,state,created,"
                "queued_at,source_item_id,external_id,input_storage_mode,input_ref,input_hash,"
                "input_bytes,result_storage_mode,artifact_schema_version,producer_attempt_id,"
                "ack_required,legacy_result_fallback,nextcloud_priority) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (job_id, profile, kind, source, self.bodies.store(job_id, payload), "queued", now,
                 now, source_item_id, external_id, storage_fields["input_storage_mode"],
                 storage_fields["input_ref"], storage_fields["input_hash"],
                 storage_fields["input_bytes"], storage_fields["result_storage_mode"],
                 storage_fields["artifact_schema_version"], storage_fields["producer_attempt_id"],
                 storage_fields["ack_required"], storage_fields["legacy_result_fallback"],
                 nextcloud_priority),
            )
            self.storage.record_admission(job_id, source, storage_fields, now)
            self._audit(
                "admission.accepted", job_id=job_id, source=source,
                from_state=None, to_state="queued", occurred=now,
                metadata={
                    "profile": profile,
                    "kind": kind,
                    "has_source_item_id": source_item_id is not None,
                    "has_external_id": external_id is not None,
                    "producer_storage": producer_storage is not None,
                    "result_storage_mode": storage_fields["result_storage_mode"],
                },
            )
            self._refresh_health_cache_locked()
        return self.status(job_id)

    @staticmethod
    def _nextcloud_priority(source: str, value: str | None) -> str:
        if value is None:
            return "historical"
        if source != "nextcloud" or not isinstance(value, str) or value not in {"historical", "new_upload"}:
            raise ValueError("nextcloud_priority requires source nextcloud and historical or new_upload")
        return value

    @staticmethod
    def nextcloud_capabilities() -> dict:
        return {
            "contract": "nextcloud-new-upload-v1", "source": "nextcloud",
            "submit_field": "nextcloud_priority", "values": ["historical", "new_upload"],
            "default": "historical", "scope": "within_source_weighted_turn",
            "requires_source_policy_for_priority": True,
            "non_preemptive": True, "queued_promotion_only": True,
            "promotion_endpoint": "/v1/jobs/{id}/nextcloud-priority",
            "idempotent_promotion": True, "replay_never_demotes": True,
            "correlation_fields": ["source", "external_id", "source_item_id"],
        }

    def _promote_nextcloud_locked(self, row, requested: str) -> None:
        # Caller holds the broker lock and transaction after identity checks.
        # Repeat/lost-ACK requests cannot create work or reset queue age.
        if (row["source"] == "nextcloud" and row["state"] == "queued"
                and requested == "new_upload" and row["nextcloud_priority"] != "new_upload"):
            self.db.execute(
                "UPDATE jobs SET nextcloud_priority='new_upload' WHERE id=? AND state='queued'",
                (row["id"],),
            )
            self._audit(
                "nextcloud.priority_promoted", job_id=row["id"], source="nextcloud",
                from_state="queued", to_state="queued", occurred=self.clock(),
                reason="confirmed new upload; source-local queued promotion",
            )

    def promote_nextcloud(self, job_id: str, body: dict) -> dict | None:
        """Monotonic queued-only metadata update with exact correlation guards."""
        if (not isinstance(body, dict) or set(body) != {
                "source", "external_id", "source_item_id", "nextcloud_priority"}
                or body["source"] != "nextcloud" or body["nextcloud_priority"] != "new_upload"):
            raise ValueError("promotion requires exact Nextcloud correlation and new_upload priority")
        for name in ("external_id", "source_item_id"):
            if self._correlation_value(name, body[name]) is None:
                raise ValueError("promotion requires both correlation IDs")
        with self.lock, self.db:
            row = self.db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
            if row is None:
                return None
            if any(row[name] != body[name] for name in ("source", "external_id", "source_item_id")):
                raise ValueError("Nextcloud promotion correlation conflict")
            self._promote_nextcloud_locked(row, "new_upload")
            return self.status(job_id)

    @staticmethod
    def _bulk_source(source: str) -> str:
        if not isinstance(source, str) or not source.strip() or len(source) > 256:
            raise ValueError("source must be a non-empty string up to 256 characters")
        return source.strip()

    def bulk_cancel_queued(
        self, source: str, *, allow_producer_storage: bool = False,
    ) -> dict[str, Any]:
        """Cancel only queued jobs for one exact source in one transaction."""
        source = self._bulk_source(source)
        now = self.clock()
        with self.lock, self.db:
            rows = list(self.db.execute(
                "SELECT id,attempt_count," + PRODUCER_STORAGE_JOB_PREDICATE +
                " AS producer_storage FROM jobs WHERE source=? AND state='queued' "
                "ORDER BY queued_at,id", (source,),
            ))
            if not allow_producer_storage and any(
                row["producer_storage"] for row in rows
            ):
                raise StorageAuthorizationRequired
            for row in rows:
                self.db.execute(
                    "UPDATE jobs SET state='cancelled',finished=? "
                    "WHERE id=? AND state='queued'", (now, row["id"]),
                )
                self.storage.record_terminal_retention(
                    row["id"], source, "cancelled", now,
                )
                self._audit(
                    "job.cancelled", job_id=row["id"], source=source,
                    attempt_no=row["attempt_count"] or None,
                    from_state="queued", to_state="cancelled",
                    reason="bulk source cancellation", occurred=now,
                )
            count = len(rows)
            self._audit(
                "source.bulk_cancel", source=source,
                reason="bulk queued cancellation", occurred=now,
                metadata={"cancelled": count},
            )
            self._refresh_health_cache_locked()
            self.completed.notify_all()
        return {"source": source, "cancelled": count}

    def bulk_retry_failed(
        self, source: str, *, allow_producer_storage: bool = False,
    ) -> dict[str, Any]:
        """Requeue only failed jobs while retaining attempts and audit history."""
        source = self._bulk_source(source)
        if source == nightly_eval.SOURCE:
            raise ValueError("nightly evaluation never retries/requeues")
        now = self.clock()
        with self.lock, self.db:
            if self.source_policy is not None and not self.source_policy.admission_allowed(source):
                raise SourceAdmissionBlocked(source)
            rows = list(self.db.execute(
                "SELECT id,attempt_count,compaction_state," + PRODUCER_STORAGE_JOB_PREDICATE +
                " AS producer_storage FROM jobs WHERE source=? AND state='failed' "
                "ORDER BY finished,id", (source,),
            ))
            if not allow_producer_storage and any(
                row["producer_storage"] for row in rows
            ):
                raise StorageAuthorizationRequired
            if any(row["compaction_state"] != "full" for row in rows):
                raise ValueError("one or more failed jobs have expired retry bodies")
            for row in rows:
                attempt_no = row["attempt_count"] or None
                self._audit(
                    "job.retry_requested", job_id=row["id"], source=source,
                    attempt_no=attempt_no, from_state="failed",
                    reason="bulk source retry", occurred=now,
                )
                self.db.execute(
                    "UPDATE jobs SET state='queued',queued_at=?,started=NULL,finished=NULL,"
                    "lease_until=NULL,error=NULL,switch_reason=NULL,result_json=NULL,"
                    "result_ref=NULL,result_hash=NULL,result_bytes=NULL,delivery_state='pending',"
                    "delivery_attempt_count=0,last_delivery_at=NULL,acked_at=NULL,"
                    "compaction_after=NULL,compaction_state='full',quarantined_at=NULL,"
                    "compacted_at=NULL,body_retention_until=NULL,"
                    "metadata_retention_until=NULL,retry_count=retry_count+1 "
                    "WHERE id=? AND state='failed'",
                    (now, row["id"]),
                )
                self.db.execute(
                    "DELETE FROM job_artifacts WHERE job_id=? AND role='result'",
                    (row["id"],),
                )
                self._audit(
                    "job.requeued", job_id=row["id"], source=source,
                    attempt_no=attempt_no, from_state="failed", to_state="queued",
                    reason="bulk source retry", occurred=now,
                )
            count = len(rows)
            self._audit(
                "source.bulk_retry", source=source,
                reason="bulk failed retry", occurred=now,
                metadata={"retried": count},
            )
            self._refresh_health_cache_locked()
            self.completed.notify_all()
        return {"source": source, "retried": count}

    @staticmethod
    def _correlation_value(name: str, value: str | None) -> str | None:
        if value is None:
            return None
        if not isinstance(value, str) or not value.strip() or len(value) > 256:
            raise ValueError(f"{name} must be a non-empty string up to 256 characters")
        return value.strip()

    def status(self, job_id: str) -> dict | None:
        with self.lock:
            row = self.db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
            return self._job(row) if row else self.storage.tombstone_status(job_id)

    @staticmethod
    def nextcloud_projection(job: dict | None) -> dict | None:
        """Opt-in final-only wire contract: no payload, thinking or raw errors."""
        if job is None:
            return None
        if job.get("source") not in NEXTCLOUD_SOURCES or job.get("profile") not in NEXTCLOUD_PROFILES:
            raise ValueError("projection requires a dedicated Nextcloud job")
        result = {name: job.get(name) for name in (
            "id", "source", "profile", "kind", "external_id", "source_item_id", "state",
            "created", "queued_at", "started", "finished", "input_hash", "input_bytes",
            "nextcloud_priority",
        )}
        result["projection"] = "nextcloud-final-v1"
        if job.get("profile") == "nextcloud-eval-qwen":
            result["request_contract"] = dict(
                schema="nextcloud-eval-qwen-v1", model="qwen3-vl:30b", think=True,
                options=dict(num_ctx=16384, num_predict=8192, temperature=0),
                keep_alive=300, stream=False,
            )
        if job.get("profile") == QWEN64_PROFILE:
            result["request_contract"] = {**QWEN64_CONTRACT, "options": dict(QWEN64_CONTRACT["options"])}
        if job.get("profile") == "nextcloud-verify-gemma26":
            result["request_contract"] = {**GEMMA26_CONTRACT,
                "options": dict(GEMMA26_CONTRACT["options"])}
        raw = job.get("result")
        if "request_contract" in result:
            # Legacy consumers pin this recipe byte-for-byte. It describes
            # profile defaults, not a claim about an individual execution TTL.
            result["request_contract_basis"] = "profile_defaults"
            configured = result["request_contract"]["keep_alive"]
            actual = None
            evidence = "not_executed"
            if job.get("state") == "completed":
                evidence = "unavailable"
                if isinstance(raw, dict):
                    actual = configured
                    evidence = "profile_default"
                    policy = raw.get("_broker_residency")
                    if (isinstance(policy, dict) and policy.get("reason") == "queued_gpu_voice"
                            and type(policy.get("effective_keep_alive_seconds")) is int
                            and type(policy.get("configured_keep_alive_seconds")) is int
                            and 0 < policy["effective_keep_alive_seconds"] <= policy["configured_keep_alive_seconds"]):
                        configured = policy["configured_keep_alive_seconds"]
                        actual = policy["effective_keep_alive_seconds"]
                        evidence = "broker_receipt"
            result["execution_keep_alive"] = {
                "configured_seconds": configured, "actual_seconds": actual,
                "evidence": evidence,
            }
        if isinstance(raw, dict):
            if job.get("profile") == QWEN64_PROFILE:
                result["execution_evidence"] = project_qwen64_evidence(raw.get("_broker_execution_evidence"))
                proof = strata.project(raw.get("_broker_execution_evidence"))
                if proof is not None:
                    # Strata answered this one: say so in both places.
                    result["execution_evidence"] = proof
                    result["request_contract"] = {**strata.NEXTCLOUD_CONTRACT,
                        "options": dict(strata.NEXTCLOUD_CONTRACT["options"])}
            # Scalars only: malformed nested values must never tunnel reasoning
            # or raw errors through an otherwise allowlisted result field.
            projected = {}
            for name in ("model", "response"):
                value = raw.get(name)
                projected[name] = value if isinstance(value, str) else None
            projected["done"] = raw.get("done") is True
            reason = raw.get("done_reason")
            projected["done_reason"] = reason if reason in ("stop", "length") else "unknown"
            for name in ("eval_count", "total_duration", "load_duration", "prompt_eval_count",
                         "prompt_eval_duration", "eval_duration"):
                value = raw.get(name)
                projected[name] = value if type(value) is int and 0 <= value <= 10**15 else None
            projected["error"] = bool(raw.get("error"))
            result["result"] = projected
        return result

    def compact_status(self, job_id: str) -> dict | None:
        return self.storage.compact_status(job_id) or self.storage.tombstone_status(job_id)

    def receipt(self, job_id: str) -> dict | None:
        return self.storage.receipt(job_id)

    def acknowledge_result(self, job_id: str, body: dict[str, Any]) -> dict | None:
        return self.storage.acknowledge_result(job_id, body)

    def acknowledge_input(self, job_id: str, body: dict[str, Any]) -> dict | None:
        return self.storage.acknowledge_input(job_id, body)

    def storage_maintenance(
        self, source: str, *, operation: str = "preview", limit: int = 100,
        confirm: bool = False, max_bytes: int = 16 * 1024 * 1024,
    ) -> dict[str, Any]:
        return self.storage.maintenance(
            source, operation=operation, limit=limit, confirm=confirm,
            max_bytes=max_bytes,
        )

    def storage_health(self) -> dict[str, Any]:
        return self.storage.health()

    def producer_storage_job(self, job_id: str) -> bool:
        with self.lock:
            active = self.db.execute(
                f"SELECT 1 FROM jobs WHERE id=? AND {PRODUCER_STORAGE_JOB_PREDICATE}",
                (job_id,),
            ).fetchone()
            if active is not None:
                return True
            return self.db.execute(
                "SELECT 1 FROM job_retention_tombstones "
                "WHERE job_id=? AND producer_attempt_id IS NOT NULL", (job_id,),
            ).fetchone() is not None

    def _job(self, row):
        data = dict(row)
        data.pop("priority", None)  # inert historic column is never public
        if data["source"] != "nextcloud":
            data.pop("nextcloud_priority", None)
        for field in LEGACY_HIDDEN_STORAGE_FIELDS:
            data.pop(field, None)
        if data["source"] in {"pilot-mainpc", nightly_eval.SOURCE} or data["profile"] in {QWEN64_PROFILE, voice.voice_cpu.PROFILE}:
            # Exact durable client correlation survives terminal payload cleanup.
            data["input_hash"] = row["input_hash"]
            data["input_bytes"] = row["input_bytes"]
        if data["profile"] in syncopia_summary.MODELS:
            data["input_hash"] = row["input_hash"]
            data["input_bytes"] = row["input_bytes"]
        try:
            data["payload"] = json.loads(self.bodies.load(data["id"], data["payload"]))
        except BodyUnavailable:
            data["payload"] = {}
        if data["profile"] == voice.voice_cpu.PROFILE and data["payload"] == {}:
            data.pop("payload")  # terminal cleanup: correlate using the original input_hash
        if data.get("result_json") is not None:
            data["result"] = json.loads(data.pop("result_json"))
        else:
            data.pop("result_json", None)
        if data["state"] == "queued":
            data["queue_position"] = self._position(row)
        return nightly_eval.projection(data) if data["source"] == nightly_eval.SOURCE else data

    def _position(self, row):
        before = self.db.execute("SELECT count(*) FROM jobs WHERE state='queued' AND "
            "(queued_at < ? OR (queued_at = ? AND id < ?))",
            (row["queued_at"], row["queued_at"], row["id"])).fetchone()[0]
        return before + 1

    def cancel(self, job_id: str) -> dict | None:
        with self.lock, self.db:
            row = self.db.execute(
                "SELECT state,source,attempt_count FROM jobs WHERE id=?", (job_id,)
            ).fetchone()
            if not row: return None
            if row["state"] == "queued":
                now = self.clock()
                self.db.execute(
                    "UPDATE jobs SET state='cancelled', finished=? WHERE id=?", (now, job_id)
                )
                self.storage.record_terminal_retention(
                    job_id, row["source"], "cancelled", now,
                )
                self._audit(
                    "job.cancelled", job_id=job_id, source=row["source"],
                    from_state="queued", to_state="cancelled", occurred=now,
                )
            # Remote Ollama cancellation is not assumed safe; a running job is
            # marked cancel_requested and releases the slot after its request returns.
            elif row["state"] == "running":
                self.db.execute("UPDATE jobs SET state='cancel_requested' WHERE id=?", (job_id,))
                self._audit(
                    "job.cancel_requested", job_id=job_id, source=row["source"],
                    attempt_no=row["attempt_count"] or None,
                    from_state="running", to_state="cancel_requested",
                )
            self._refresh_health_cache_locked()
            self.completed.notify_all()
        return self.status(job_id)

    def retry(self, job_id: str) -> dict | None:
        """Explicitly requeue a failed/cancelled job without changing payload."""
        with self.lock, self.db:
            row = self.db.execute(
                "SELECT state,source,attempt_count,compaction_state "
                "FROM jobs WHERE id=?", (job_id,)
            ).fetchone()
            if row is None:
                if self.db.execute(
                    "SELECT 1 FROM job_retention_tombstones WHERE job_id=?", (job_id,),
                ).fetchone() is not None:
                    raise ValueError("job retry retention has expired")
                return None
            if row["source"] == nightly_eval.SOURCE:
                raise ValueError("nightly evaluation never retries/requeues")
            if row["state"] not in {"failed", "cancelled"}:
                raise ValueError("only failed or cancelled jobs may be retried")
            fence = self.executor_fence()
            if (fence and fence["job_id"] == job_id
                    and fence["request_id"].startswith((llamacpp.PREFIX, llamacpp_chat.PREFIX))):
                raise ValueError("llama.cpp outcome unresolved; reconcile exact receipt before retry")
            if row["compaction_state"] != "full":
                raise ValueError("job retry retention has expired")
            if self.source_policy is not None and not self.source_policy.admission_allowed(row["source"]):
                raise SourceAdmissionBlocked(row["source"])
            if row['source'] == ASR_PROFILE:
                if self.source_policy is not None and not self.source_policy.admission_allowed(ASR_PROFILE):
                    raise SourceAdmissionBlocked(ASR_PROFILE)
            now = self.clock()
            self._audit(
                "job.retry_requested", job_id=job_id, source=row["source"],
                attempt_no=row["attempt_count"] or None,
                from_state=row["state"], reason="explicit retry", occurred=now,
            )
            self.db.execute(
                "UPDATE jobs SET state='queued',queued_at=?,started=NULL,finished=NULL,"
                "lease_until=NULL,error=NULL,switch_reason=NULL,result_json=NULL,"
                "result_ref=NULL,result_hash=NULL,result_bytes=NULL,delivery_state='pending',"
                "delivery_attempt_count=0,last_delivery_at=NULL,acked_at=NULL,"
                "compaction_after=NULL,compaction_state='full',quarantined_at=NULL,"
                "compacted_at=NULL,body_retention_until=NULL,"
                "metadata_retention_until=NULL,retry_count=retry_count+1 WHERE id=?",
                (now, job_id),
            )
            self.db.execute(
                "DELETE FROM job_artifacts WHERE job_id=? AND role='result'", (job_id,)
            )
            self._audit(
                "job.requeued", job_id=job_id, source=row["source"],
                attempt_no=row["attempt_count"] or None,
                from_state=row["state"], to_state="queued",
                reason="explicit retry", occurred=now,
            )
            self._refresh_health_cache_locked()
            self.completed.notify_all()
        return self.status(job_id)

    def renew_lease(self, job_id: str, lease_seconds: float | None = None) -> dict | None:
        """Renew an active attempt lease; useful for future external executors."""
        duration = self.lease_seconds if lease_seconds is None else float(lease_seconds)
        if duration <= 0:
            raise ValueError("lease_seconds must be positive")
        with self.lock, self.db:
            row = self.db.execute(
                "SELECT state,source,attempt_count,lease_until FROM jobs WHERE id=?",
                (job_id,),
            ).fetchone()
            if row is None:
                return None
            if row["state"] not in {"running", "cancel_requested"}:
                raise ValueError("only an active job lease may be renewed")
            now = self.clock()
            lease_until = now + duration
            self.db.execute(
                "UPDATE jobs SET lease_until=? WHERE id=?", (lease_until, job_id)
            )
            self.db.execute(
                "UPDATE job_attempts SET lease_until=? WHERE job_id=? AND attempt_no=?",
                (lease_until, job_id, row["attempt_count"]),
            )
            self._audit(
                "lease.renewed", job_id=job_id, source=row["source"],
                attempt_no=row["attempt_count"], from_state=row["state"],
                to_state=row["state"], occurred=now,
                metadata={"previous_lease_until": row["lease_until"],
                          "lease_until": lease_until},
            )
        return self.status(job_id)

    def attempts(self, job_id: str) -> list[dict[str, Any]] | None:
        with self.lock:
            exists = self.db.execute("SELECT 1 FROM jobs WHERE id=?", (job_id,)).fetchone()
            return attempt_history(self.db, job_id) if exists else None

    def audit_events(
        self, *, limit: int = 100, job_id: str | None = None,
        source: str | None = None, since: float | None = None,
        include_producer_storage: bool = True,
    ) -> list[dict[str, Any]]:
        with self.lock:
            return audit_history(
                self.db, limit=limit, job_id=job_id, source=source, since=since,
                include_producer_storage=include_producer_storage,
            )

    def analytics(
        self, policy: SourcePolicy | None = None,
        windows: tuple[int, ...] = (300, 1_800, 10_800, 86_400),
    ) -> dict[str, Any]:
        policy_snapshot = policy.snapshot() if policy is not None else None
        with self.lock:
            return analytics_snapshot(
                self.db, now=self.clock(), policy_snapshot=policy_snapshot,
                windows=windows,
            )

    @staticmethod
    def _observer_error(error: sqlite3.Error) -> dict[str, str]:
        """Return safe, actionable SQLite observer diagnostics."""
        if isinstance(error, ForecastSnapshotChanged):
            return {"reason": str(error), "reason_code": "scheduler_snapshot_changed"}
        sqlite_error = getattr(error, "sqlite_errorname", None)
        if not sqlite_error:
            message = str(error).lower()
            if "interrupted" in message:
                sqlite_error = "SQLITE_INTERRUPT"
            elif "locked" in message or "busy" in message:
                sqlite_error = "SQLITE_BUSY"
            elif "no such table" in message or "no such index" in message:
                sqlite_error = "SQLITE_SCHEMA"
            else:
                sqlite_error = "SQLITE_ERROR"
        LOGGER.warning(json.dumps({
            "event": "observer.read_failed", "sqlite_error": sqlite_error,
        }, sort_keys=True))
        return {
            "reason": "database observer read unavailable",
            "sqlite_error": sqlite_error,
        }

    def _observer_read(self, reader, *, operation="observer"):
        """Run a bounded read without waiting for the dispatcher connection."""
        connection = None
        started = time.monotonic()
        deadline = started + OBSERVER_READ_DEADLINE_SECONDS
        try:
            connection = sqlite3.connect(
                self.database, timeout=OBSERVER_READ_DEADLINE_SECONDS,
            )
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA query_only=ON")
            connection.execute(
                f"PRAGMA busy_timeout={int(OBSERVER_READ_DEADLINE_SECONDS * 1_000)}"
            )
            connection.set_progress_handler(
                lambda: int(time.monotonic() >= deadline), 1_000,
            )
            # A consistent, bounded WAL snapshot; finally closes even on interrupt.
            connection.execute("BEGIN")
            return reader(connection), None
        except sqlite3.Error as error:
            LOGGER.warning(json.dumps({"event": "observer.operation_failed",
                "operation": operation, "elapsed_ms": round((time.monotonic()-started)*1000, 3)}, sort_keys=True))
            return None, self._observer_error(error)
        finally:
            if connection is not None:
                connection.close()

    @staticmethod
    def _observation(
        state: str, now: float, error: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        observation: dict[str, Any] = {"state": state, "observed_at": now}
        if error is not None:
            observation.update(error)
        return observation

    def forecast(
        self, policy: SourcePolicy | None = None, limit: int = 10, *,
        include_producer_storage: bool = True,
    ) -> dict:
        """Read-only projection of upcoming dispatcher selections.

        The projection never mutates the queue, leases, accumulators or batch
        state: it simulates the same ``_select_candidate`` routine on private
        copies and is explicitly contingent on later admissions and state
        changes.  It uses the same model/source time-batch selector as real
        dispatch and advances only a private cycle copy with observed per-lane
        duration estimates.  A locked database yields ``unavailable`` instead
        of fake emptiness.  Bounded by ``limit`` (1..20) next selections.
        """
        now = self.clock()
        data, error = self._observer_read(
            lambda db: self._forecast(
                db, policy, now, limit,
                include_producer_storage=include_producer_storage,
            ),
        )
        if data is None:
            return {
                "contingent": True,
                "unavailable": True,
                "reason": (error or {}).get("reason", "database observer read unavailable"),
            }
        return data

    def _forecast(
        self, db, policy, now: float, limit: int, *,
        include_producer_storage: bool = True,
    ) -> dict[str, Any]:
        """Projection body; reads only, never writes."""
        if policy is None:
            policy = self.source_policy
        if policy is not None:
            policy = ForecastPolicy(policy.snapshot())
        bounded = max(1, min(int(limit), 20))
        allowed = None
        if policy is not None:
            allowed = policy.enabled_sources()
        running = db.execute(
            "SELECT profile,json_extract(payload, '$.model') AS target_model FROM jobs WHERE state IN ('running','cancel_requested')" +
            ("" if include_producer_storage else " AND " + PUBLIC_JOB_PREDICATE) +
            " LIMIT 1"
        ).fetchone()
        # The next dispatch can occur only after the one active job completes.
        # Project that slot release; keep all other hard eligibility checks.
        candidates = self._candidates(
            allowed, db=db, release_running=running is not None,
            limit_per_source=1 if policy is not None else bounded,
            include_producer_storage=include_producer_storage,
            source_priority=policy is not None,
        )
        snapshot = self._scheduler_snapshot or {}
        if include_producer_storage and snapshot.get("committed") is False:
            raise ForecastSnapshotChanged("scheduler transaction rolled back; projection needs a fresh committed snapshot")
        anchor = snapshot.get("audit_sequence") if include_producer_storage else None
        if anchor is not None:
            latest = db.execute("SELECT COALESCE(MAX(sequence),0) FROM audit_events").fetchone()[0]
            active_ids = tuple((snapshot.get("active_time_batches") or {}).keys())
            terminal_clause = ""
            values = (anchor,)
            if active_ids:
                terminal_clause = (" OR (event_type IN ('job.completed','job.failed','job.cancelled',"
                    "'lease.expired') AND job_id IN (" + ",".join("?" for _ in active_ids) + "))")
                values += active_ids
            # Range seek from the committed anchor. Admissions do not change
            # scheduler accounting and must not make the forecast unavailable.
            changed = db.execute(
                "SELECT 1 FROM audit_events WHERE sequence>? AND "
                "(event_type='scheduler.selected'" + terminal_clause + ") LIMIT 1", values).fetchone()
            if latest < anchor or changed:
                raise ForecastSnapshotChanged("scheduler snapshot changed during observer read; retry")
        # Public ranking must not reveal hidden activity through global
        # model turns, budgets, duration estimates or active attempts.
        # Simulate fresh accounting instead of subtracting interleaved charges.
        cycle = deepcopy(snapshot.get("time_cycle")) if include_producer_storage else None
        estimates = dict(snapshot.get("duration_estimates") or {}) if include_producer_storage else {}
        active_batches = (snapshot.get("active_time_batches") or {}) if include_producer_storage else {}
        batches = deepcopy(snapshot.get("model_batches") or {}) if include_producer_storage else {}
        projected_now = now
        # The active lease will release before any projected selection.  Its
        # true duration is unknown until completion, so forecast uses the same
        # lane estimate it uses for all subsequent non-preemptive boundaries.
        if running is not None and active_batches:
            for active in active_batches.values():
                lane = tuple(active["lane"])
                elapsed = max(0.0, now - float(active["started"]))
                duration = max(elapsed, self._forecast_duration(lane, estimates))
                projected_now = now + duration - elapsed
                if policy is not None:
                    self._record_time_usage(cycle, lane, duration, batches, projected_now)
        remaining = [dict(row) for row in candidates]
        selections: list[dict[str, Any]] = []
        schedule_boundary = False
        # A currently delayed source can become eligible during projected
        # execution. It was excluded by _candidates; never predict past its
        # first possible arrival without rebuilding the eligible set.
        # Source cooldowns do not identify the originating job's visibility.
        # The public hypothetical must not depend on unidentifiable private work.
        delayed = (db.execute(
            "SELECT MIN(s.next_allowed) FROM source_schedules s "
            "WHERE s.next_allowed>? AND EXISTS(SELECT 1 FROM jobs j "
            "WHERE j.source=s.source AND j.state='queued')", (now,)).fetchone()[0]
            if include_producer_storage else None)
        if delayed is not None and (projected_now >= delayed or
                (running is not None and not active_batches)):
            schedule_boundary = True
        for _ in range(bounded):
            if schedule_boundary:
                break
            if not remaining:
                break
            if policy is None:
                picked = remaining[0]
                mode, reason = "fifo", "oldest queued job"
                eligible = [picked["source"]]
                decision: dict[str, Any] = {}
            else:
                projected_policy = policy
                picked, cycle, decision = self._time_batch_pick(
                    remaining, projected_policy, projected_now, cycle, batches,
                    active_batches={}, reference_cycle=(snapshot.get("time_cycle") or {})
                    if include_producer_storage else {},
                )
                if picked is None:
                    break
                mode, reason = decision["mode"], decision["reason"]
                eligible = decision["eligible_sources"]
            queued_at = picked["queued_at"] if picked["queued_at"] is not None else picked["created"]
            wait = max(0.0, now - queued_at)
            lane = self._lane_key(picked)
            selections.append({
                "job_id": picked["id"],
                "source": picked["source"],
                "profile": picked["profile"],
                "model": self._lane_key(picked)[1],
                "weight": (projected_policy.weight(picked["source"]) or 1.0) if policy else 1.0,
                "mode": mode,
                "reason": reason,
                "eligible_sources": eligible,
                "wait_seconds": round(wait, 3),
            })
            if picked["source"] == "nextcloud":
                selections[-1]["nextcloud_priority"] = picked["nextcloud_priority"]
            remaining = [row for row in remaining if row["id"] != picked["id"]]
            if len(selections) < bounded:
                if policy is not None:
                    successor = self._forecast_lane_successor(db, picked, include_producer_storage)
                else:
                    successor = None
                if successor is not None:
                    remaining.append(dict(successor))
                    remaining.sort(key=lambda row: (
                        row["queued_at"] if row["queued_at"] is not None else row["created"], row["id"]))
            duration = self._forecast_duration(lane, estimates)
            projected_now += duration
            if policy is not None:
                self._record_time_usage(cycle, lane, duration, batches, projected_now)
            if (PROFILES[picked["profile"]].min_interval_seconds
                    or (delayed is not None and projected_now >= delayed)):
                schedule_boundary = True
                break  # Source eligibility must be recomputed at this boundary.
        result = {
            "contingent": True,
            "contingency": (
                "read-only time-batch projection; non-preemptive boundaries use "
                + ("recent execution estimates" if include_producer_storage else "default execution estimates")
                + " and change as jobs are admitted, complete or policy reloads"
            ),
            "current_model": (running["target_model"] or PROFILES[running["profile"]].model) if running else None,
            "next_selections": selections,
            "dispatch_holds": [],
        }
        if db.execute("SELECT paused FROM queue_control WHERE id=1").fetchone()[0]:
            result["dispatch_holds"].append("Queue is paused; projection applies only after resume")
        if db.execute("SELECT 1 FROM gpu_executor_fences LIMIT 1").fetchone():
            result["dispatch_holds"].append(
                "Executor fence exists; projection requires release or confirmed compatible reuse")
        if schedule_boundary:
            result["dispatch_holds"].append(
                "Projection stops at a source interval boundary; eligibility must be recomputed")
        if not include_producer_storage:
            result["contingency"] += (
                "; public-only hypothetical excludes private jobs and starts fresh scheduler "
                "accounting and cooldowns; it cannot prove global order")
        # One canonical scenario for all sources; the legacy field is the
        # same conditional projection, never a guaranteed dispatch order.
        result["conditional_scenario"] = {
            "basis": "all_eligible_sources",
            "next_selections": selections,
            "stop_reason": "source_schedule_recheck_required" if schedule_boundary else None,
        }
        return result

    def dashboard(
        self, policy: SourcePolicy | None = None, *,
        include_producer_storage: bool = True,
    ) -> dict:
        """Payload-free live queue data for the local operational dashboard."""
        if policy is None:
            policy = self.source_policy
        policy_snapshot = policy.snapshot() if policy is not None else None
        source_weights = {
            name: entry.get("weight")
            for name, entry in ((policy_snapshot or {}).get("sources") or {}).items()
        }
        now = self.clock()
        def read_dashboard(db):
            timings = {}
            def stage(name, reader):
                started = time.monotonic()
                try:
                    return reader()
                finally:
                    timings[name] = round((time.monotonic()-started)*1000, 3)
            try:
                data = stage("snapshot", lambda: dashboard_snapshot(
                    db, now=now, policy_snapshot=policy_snapshot,
                    include_producer_storage=include_producer_storage))
                data["queue_paused"] = bool(db.execute("SELECT paused FROM queue_control WHERE id=1").fetchone()[0])
                try:
                    data["forecast"] = stage("forecast", lambda: self._forecast(
                        db, ForecastPolicy(policy_snapshot) if policy_snapshot is not None else None,
                        now, 10, include_producer_storage=include_producer_storage))
                except ForecastSnapshotChanged as error:
                    # The queue snapshot is still live; only the projection
                    # needs a retry. Do not discard otherwise valid counters.
                    data["forecast"] = {"contingent": True, "unavailable": True,
                                        "reason": str(error)}
                data["history"] = stage("history", lambda: self._terminal_history(
                    db, limit=10, include_producer_storage=include_producer_storage,
                    source_weights=source_weights))
                return data
            finally:
                LOGGER.info(json.dumps({"event": "observer.dashboard_timing",
                    "public": not include_producer_storage, "stages_ms": timings}, sort_keys=True))
        snapshot, error = self._observer_read(read_dashboard, operation="dashboard")
        if snapshot is not None:
            snapshot["observation"] = self._observation("live", now)
            self._dashboard_cache[include_producer_storage] = snapshot
            return snapshot
        if include_producer_storage in self._dashboard_cache:
            stale = deepcopy(self._dashboard_cache[include_producer_storage])
            stale["observation"] = self._observation("stale", now, error)
            return stale
        # An observer timeout or lock is not evidence that the queue is empty.
        return {"observation": self._observation("unavailable", now, error)}

    def dashboard_etag(
        self, policy: SourcePolicy | None = None, *,
        include_producer_storage: bool = True,
    ) -> str:
        """Return a cheap validator without running dashboard observer queries."""
        if policy is None:
            policy = self.source_policy
        policy_snapshot = policy.snapshot() if policy is not None else None
        # Never queue an HTTP validator behind a long dispatcher transaction.
        # A busy writer gets an uncacheable unique revision, not a validator
        # based on uncommitted total_changes and an older reader snapshot.
        acquired = self.lock.acquire(blocking=False)
        try:
            changes = self.db.total_changes if acquired else uuid.uuid4().hex
        finally:
            if acquired:
                self.lock.release()
        revision = {
            "database_changes": changes,
            "include_producer_storage": include_producer_storage,
            "instance": self._dashboard_instance,
            "policy": policy_snapshot,
            # Dashboard windows, delayed state, forecasts, timestamps and
            # observer availability can change without a database write.
            # Match the HTML refresh cadence so a cached response is never
            # reused for more than one 30-second observation interval.
            "time_epoch": int(self.clock() // DASHBOARD_VALIDATOR_INTERVAL_SECONDS),
        }
        digest = hashlib.sha256(json.dumps(
            revision, sort_keys=True, separators=(",", ":"),
        ).encode("utf-8")).hexdigest()
        return f'"{digest}"'

    def _terminal_history(
        self, db, *, limit: int, cursor: tuple[float, str] | None = None,
        include_producer_storage: bool = True,
        source_weights: dict[str, Any] | None = None,
    ):
        values: list[Any] = []
        clause = ""
        if cursor is not None:
            # A row-value range follows the index ordering without turning the
            # keyset predicate into a multi-index OR that needs a temp sort.
            clause = " AND (finished,id) < (?,?)"
            values.extend(cursor)
        storage_clause = "" if include_producer_storage else " AND " + PUBLIC_JOB_PREDICATE
        history_index = (
            "jobs_terminal_history_v3" if include_producer_storage
            else "jobs_public_terminal_history"
        )
        rows = db.execute(
            "SELECT id,source,profile,state,created,started,finished,attempt_count,retry_count, "
            + MODEL_IDENTITY_SQL + " "
            + f"FROM jobs INDEXED BY {history_index} "
            "WHERE state IN ('completed','failed','cancelled') AND finished IS NOT NULL"
            + storage_clause + clause +
            " ORDER BY finished DESC,id DESC LIMIT ?",
            (*values, max(1, min(limit, 30))),
        )
        weights = source_weights or {}
        history = []
        for row in rows:
            item = history_display(dict(row))
            item["weight"] = weights.get(item["source"])
            history.append(item)
        return history

    def terminal_history(
        self, *, limit: int = 30, cursor: tuple[float, str] | None = None,
        include_producer_storage: bool = True,
        source_weights: dict[str, Any] | None = None,
    ):
        data, error = self._observer_read(lambda db: self._terminal_history(
            db, limit=limit, cursor=cursor,
            include_producer_storage=include_producer_storage,
            source_weights=source_weights,
        ))
        if data is None:
            return {"unavailable": True, "reason": (error or {}).get("reason")}
        next_cursor = None if not data else [data[-1]["finished"], data[-1]["id"]]
        return {"items": data, "next_cursor": next_cursor}

    def correlations(
        self, *, source: str | None = None, source_item_id: str | None = None,
        external_id: str | None = None, limit: int = 100,
        include_producer_storage: bool = True,
    ) -> list[dict[str, Any]]:
        if source_item_id is None and external_id is None:
            raise ValueError("source_item_id or external_id is required")
        clauses = []
        values: list[Any] = []
        for column, value in (
            ("source", source),
            ("source_item_id", source_item_id),
            ("external_id", external_id),
        ):
            if value is not None:
                clauses.append(f"{column}=?")
                values.append(value)
        bounded_limit = max(1, min(int(limit), 1_000))
        if not include_producer_storage:
            clauses.append(f"NOT {PRODUCER_STORAGE_JOB_PREDICATE}")
        with self.lock:
            rows = self.db.execute(
                "SELECT id AS job_id,source,profile,state,created,finished,"
                "source_item_id,external_id,nextcloud_priority FROM jobs WHERE "
                + " AND ".join(clauses)
                + " ORDER BY created DESC,id DESC LIMIT ?",
                (*values, bounded_limit),
            )
            result = [dict(row) for row in rows]
            for job in result:
                if job["source"] != "nextcloud":
                    job.pop("nextcloud_priority", None)
            return result

    def _candidates(self, allowed_sources: frozenset[str] | None = None, db=None,
                    release_running: bool = False, limit_per_source: int | None = None,
                    include_producer_storage: bool = True, source_priority: bool = True):
        """Eligible rows in global age order; source heads apply local priority.

        Per-source concurrency and min-interval backpressure are applied here
        exactly as before; this method returns the full ordered candidate list
        so a weighted policy can pick a source fairly.  ``db`` may be an
        observer connection for read-only projections.
        """
        connection = db if db is not None else self.db
        if allowed_sources is not None and not allowed_sources:
            return []
        if limit_per_source is not None and source_priority:
            # A prefix per SOURCE cannot reveal a deep competing MODEL lane.
            # Enumerate raw profile/model identities from the compact expression
            # index, then seek N rows per raw lane (profiles sharing a model are
            # merged by _source_heads). This suffices for N exact selections.
            index = "jobs_model_heads_all" if include_producer_storage else "jobs_model_heads_public"
            public = "" if include_producer_storage else " AND " + PUBLIC_JOB_PREDICATE
            sources = sorted(allowed_sources) if allowed_sources is not None else [
                row[0] for row in connection.execute(
                    "SELECT DISTINCT source FROM jobs INDEXED BY jobs_state_source WHERE state='queued'")]
            heads = []
            for source in sources:
                for identity in self._queued_model_identities(connection, index, public, source):
                    if len(heads) >= FORECAST_MAX_RAW_LANES:
                        # A partial competitor set must never appear ranked.
                        raise ForecastSnapshotChanged("forecast raw lane limit exceeded")
                    heads.extend(connection.execute(
                        "SELECT id,profile,source,created,queued_at,attempt_count,external_id,source_item_id,"
                        f"nextcloud_priority,{QUEUED_MODEL_SQL} AS target_model "
                        f"FROM jobs INDEXED BY {index} WHERE state='queued' AND source=? AND profile=? "
                        f"AND {QUEUED_MODEL_SQL} IS ?" + public +
                        f" ORDER BY {SOURCE_PRIORITY_SQL},queued_at,id LIMIT ?",
                        (source, identity["profile"], identity["target_model"], limit_per_source)))
            running = dict(connection.execute(
                "SELECT source,count(*) FROM jobs WHERE state IN ('running','cancel_requested')" +
                public + " GROUP BY source"))
            schedules = (dict(connection.execute("SELECT source,next_allowed FROM source_schedules"))
                         if include_producer_storage else {})
            now = self.clock()
            return sorted((row for row in heads
                if (release_running or running.get(row['source'], 0) < PROFILES[row['profile']].max_concurrency)
                and (schedules.get(row['source']) is None or schedules[row['source']] <= now)),
                key=lambda row: (
                    0 if row["source"] == "nextcloud" and row["nextcloud_priority"] == "new_upload" else 1,
                    row["queued_at"] if row["queued_at"] is not None else row["created"], row["id"]))
        if limit_per_source is not None:
            # Without policy, retain the original bounded FIFO observer path.
            sources = sorted(allowed_sources) if allowed_sources is not None else [
                row[0] for row in connection.execute(
                    "SELECT DISTINCT source FROM jobs INDEXED BY jobs_state_source WHERE state='queued'")]
            priority = ("CASE WHEN source='nextcloud' AND nextcloud_priority='new_upload' "
                        "THEN 0 ELSE 1 END,") if source_priority else ""
            index = "jobs_observer_heads" if source_priority else "jobs_observer_fifo"
            if not include_producer_storage:
                index = index.replace("jobs_observer_", "jobs_observer_public_")
            public = "" if include_producer_storage else " AND " + PUBLIC_JOB_PREDICATE
            heads = []
            for source in sources:
                heads.extend(connection.execute(
                    "SELECT id,profile,source,created,queued_at,attempt_count,external_id,source_item_id,"
                    "nextcloud_priority,json_extract(payload,'$.model') AS target_model "
                    f"FROM jobs INDEXED BY {index} WHERE state='queued' AND source=?" + public +
                    " ORDER BY " + priority + "queued_at,id LIMIT ?", (source, limit_per_source)))
            running = dict(connection.execute(
                "SELECT source,count(*) FROM jobs WHERE state IN ('running','cancel_requested')" +
                public + " GROUP BY source"))
            schedules = (dict(connection.execute("SELECT source,next_allowed FROM source_schedules"))
                         if include_producer_storage else {})
            now = self.clock()
            return sorted((row for row in heads
                if (release_running or running.get(row['source'], 0) < PROFILES[row['profile']].max_concurrency)
                and (schedules.get(row['source']) is None or schedules[row['source']] <= now)),
                key=lambda row: (row['queued_at'], row['id']))
        # Scheduler selection never needs payload/result_json.  Keeping this
        # projection narrow for both observers and the real dispatcher avoids
        # materializing every queued request while sorting a large backlog.
        query = (
            "SELECT id,profile,source,created,queued_at,attempt_count,external_id,source_item_id,nextcloud_priority,json_extract(payload, '$.model') AS target_model "
            "FROM jobs INDEXED BY jobs_queued_candidates WHERE state='queued'"
        )
        values: tuple = ()
        if allowed_sources is not None:
            placeholders = ",".join("?" for _ in allowed_sources)
            query += f" AND source IN ({placeholders})"
            values = tuple(sorted(allowed_sources))
        if not include_producer_storage:
            query += " AND " + PUBLIC_JOB_PREDICATE
        query += " ORDER BY queued_at, id"
        now = self.clock()
        running_by_source = dict(connection.execute(
            "SELECT source,count(*) FROM jobs "
            "WHERE state IN ('running','cancel_requested') GROUP BY source"
        ))
        schedules = dict(connection.execute(
            "SELECT source,next_allowed FROM source_schedules"
        ))
        candidates = []
        for row in connection.execute(query, values):
            profile = PROFILES[row["profile"]]
            running = 0 if release_running else running_by_source.get(row["source"], 0)
            next_allowed = schedules.get(row["source"])
            if running < profile.max_concurrency and (next_allowed is None or next_allowed <= now):
                candidates.append(row)
        return candidates

    @staticmethod
    def _forecast_lane_successor(connection, picked, include_producer_storage):
        """Replenish only the raw lane just consumed, with one indexed seek.

        Materializing N rows for EVERY profile/model/source overreads heavily
        when the forecast can only select N total jobs. One head per raw lane
        plus at most N-1 replenishments preserves the exact same selection set.
        """
        index = "jobs_model_heads_all" if include_producer_storage else "jobs_model_heads_public"
        public = "" if include_producer_storage else " AND " + PUBLIC_JOB_PREDICATE
        priority = 0 if picked["source"] == "nextcloud" and picked["nextcloud_priority"] == "new_upload" else 1
        values = (picked["source"], picked["profile"], picked["target_model"])
        if picked["queued_at"] is None:  # Legacy NULLs sort before non-NULLs.
            after = (f" AND ({SOURCE_PRIORITY_SQL}>? OR ({SOURCE_PRIORITY_SQL}=? AND "
                     "(queued_at IS NOT NULL OR (queued_at IS NULL AND id>?))))")
            values += (priority, priority, picked["id"])
        else:
            after = f" AND ({SOURCE_PRIORITY_SQL},queued_at,id)>(?,?,?)"
            values += (priority, picked["queued_at"], picked["id"])
        return connection.execute(
            "SELECT id,profile,source,created,queued_at,attempt_count,external_id,source_item_id,"
            f"nextcloud_priority,{QUEUED_MODEL_SQL} AS target_model "
            f"FROM jobs INDEXED BY {index} WHERE state='queued' AND source=? AND profile=? "
            f"AND {QUEUED_MODEL_SQL} IS ?" + public + after +
            f" ORDER BY {SOURCE_PRIORITY_SQL},queued_at,id LIMIT 1", values).fetchone()

    @staticmethod
    def _queued_model_identities(connection, index, public, source):
        """Skip-seek distinct raw lanes without GROUP BY scanning the backlog.

        Each seek touches only the next profile/model key in the expression
        index. NULL model keys represent legacy profile defaults. LIMIT applies
        before any queued payload is fetched, including on public-only reads.
        """
        prefix = f"FROM jobs INDEXED BY {index} WHERE state='queued' AND source=?" + public
        profile, after_profile = None, ""
        while True:
            values = (source,) if profile is None else (source, profile)
            row = connection.execute(
                "SELECT profile " + prefix + after_profile + " ORDER BY profile LIMIT 1", values).fetchone()
            if row is None:
                return
            profile = row["profile"]
            after_model, values = "", (source, profile)
            while True:
                identity = connection.execute(
                    f"SELECT profile,{QUEUED_MODEL_SQL} AS target_model " + prefix +
                    " AND profile=?" + after_model + f" ORDER BY {QUEUED_MODEL_SQL} LIMIT 1",
                    values).fetchone()
                if identity is None:
                    break
                yield identity
                model = identity["target_model"]
                if model is None:
                    after_model, values = f" AND {QUEUED_MODEL_SQL} IS NOT NULL", (source, profile)
                else:
                    after_model, values = f" AND {QUEUED_MODEL_SQL}>?", (source, profile, model)
            after_profile = " AND profile>?"

    @staticmethod
    def _lane_key(row) -> tuple[str, str]:
        return (str(row["source"]), (row["target_model"] if "target_model" in row.keys() else json.loads(row["payload"]).get("model")) or PROFILES[row["profile"]].model)

    @staticmethod
    def _source_heads(candidates) -> dict[tuple[str, str], Any]:
        """FIFO heads of all actual-model lanes, after source-local priority.

        Nextcloud's new-upload class is strict: historical lanes are invisible
        while any locally eligible new upload remains.
        """
        new_upload = any(row["source"] == "nextcloud"
                         and row["nextcloud_priority"] == "new_upload" for row in candidates)
        heads: dict[tuple[str, str], Any] = {}
        for row in candidates:
            if (new_upload and row["source"] == "nextcloud"
                    and row["nextcloud_priority"] != "new_upload"):
                continue
            heads.setdefault(Broker._lane_key(row), row)
        return heads

    def _restore_model_batches(self) -> None:
        """Resume source-local turns from existing transactional claim evidence.

        No new state table or queue rewrite. Only the latest selected event's
        metadata and its attempt are fetched per backlogged source. Finding the
        latest sequence uses a bounded source/sequence seek, not a history scan;
        sequence (not wall clock) remains authoritative after a clock adjustment.
        Source execution-time budgets still start afresh on process restart.
        """
        sources = self.db.execute(
            "SELECT DISTINCT source FROM jobs INDEXED BY jobs_state_source "
            "WHERE state IN ('queued','running','cancel_requested')").fetchall()
        for (source,) in sources:
            row = self.db.execute(
                "SELECT metadata_json,job_id,attempt_no FROM audit_events "
                "INDEXED BY audit_scheduler_turns WHERE source=? AND event_type='scheduler.selected' "
                "ORDER BY sequence DESC LIMIT 1", (source,)).fetchone()
            if row is None:
                continue
            try:
                turn = json.loads(row["metadata_json"]).get("model_batch")
                if not turn or turn.get("version") != 1:
                    continue
                # Internal persisted evidence, nevertheless refuse malformed state.
                if (not isinstance(turn.get("model"), str)
                        or not isinstance(turn.get("order"), list)
                        or not all(isinstance(model, str) for model in turn["order"])
                        or not isinstance(turn.get("waiting_since"), dict)
                        or not all(isinstance(model, str) and isinstance(value, (int, float))
                                   and math.isfinite(value)
                                   for model, value in turn["waiting_since"].items())
                        or not isinstance(turn.get("jobs"), int) or turn["jobs"] < 1
                        or not isinstance(turn.get("seconds"), (int, float))
                        or not math.isfinite(turn["seconds"]) or turn["seconds"] < 0):
                    continue
                attempt = self.db.execute(
                    "SELECT started,finished FROM job_attempts WHERE job_id=? AND attempt_no=?",
                    (row["job_id"], row["attempt_no"])).fetchone()
                if attempt is not None and attempt["started"] is not None:
                    # An unconfirmed attempt cannot buy a new model-time slice.
                    finished = attempt["finished"]
                    turn["seconds"] += (max(0.0, finished - attempt["started"])
                                        if finished is not None else MODEL_BATCH_MAX_SECONDS)
                    turn["waiting_since"][turn["model"]] = (
                        finished if finished is not None else self.clock())
                else:
                    # Missing attempt evidence is not proof of zero runtime.
                    turn["seconds"] += MODEL_BATCH_MAX_SECONDS
                    turn["waiting_since"][turn["model"]] = self.clock()
                self._model_batches[source] = turn
            except (TypeError, ValueError, AttributeError):
                continue

    @staticmethod
    def _policy_signature(policy: SourcePolicy) -> tuple[tuple[str, float], ...]:
        sources = policy.snapshot().get("sources", {})
        return tuple(
            (source, float(entry["weight"]))
            for source, entry in sorted(sources.items())
            if entry.get("enabled", True)
        )

    def _model_source_heads(self, candidates, batches, now):
        """One rotating model head per source; rotation spends no source share."""
        lanes = self._source_heads(candidates)
        by_source: dict[str, list[tuple[str, str]]] = {}
        for key in lanes:
            by_source.setdefault(key[0], []).append(key)
        available, reasons = {}, {}
        for source, keys in by_source.items():
            ready = {key[1] for key in keys}
            turn = batches.setdefault(source, {
                "version": 1, "model": None, "jobs": 0, "seconds": 0.0,
                "order": [], "waiting_since": {},
            })
            # A finite FIFO of ready model turns, not oldest-job competition.
            # New models join at the tail, so they cannot repeatedly overtake an
            # already-waiting third model.
            turn["order"] = list(dict.fromkeys(m for m in turn["order"] if m in ready))
            turn["waiting_since"] = {
                m: value for m, value in turn["waiting_since"].items() if m in ready}
            for key in keys:  # candidates/heads are in FIFO order
                model = key[1]
                if model not in turn["order"]:
                    # The active model is parked at the tail for its NEXT turn.
                    # A newcomer joins after existing waiters, before that turn.
                    if turn["model"] in turn["order"]:
                        turn["order"].insert(turn["order"].index(turn["model"]), model)
                    else:
                        turn["order"].append(model)
                head = lanes[key]
                queued_at = head["queued_at"] if head["queued_at"] is not None else head["created"]
                # First observation may follow a long attempt in another
                # source. That waiting time is real, not a fresh wait budget.
                turn["waiting_since"].setdefault(model, min(now, queued_at))
            current = turn["model"]
            others = [model for model in turn["order"] if model != current]
            reason = "model affinity"
            if current not in ready:
                model, reason = turn["order"][0], "ready model turn"
            elif others and turn["jobs"] >= MODEL_BATCH_MAX_JOBS:
                model, reason = others[0], "model job limit"
            elif others and turn["seconds"] >= MODEL_BATCH_MAX_SECONDS:
                model, reason = others[0], "model execution-time limit"
            elif others and any(now - turn["waiting_since"][m] >= MODEL_BATCH_MAX_WAIT_SECONDS
                                for m in others):
                model, reason = others[0], "competing model wait limit"
            else:
                model = current
            available[source] = lanes[(source, model)]
            reasons[source] = reason
        return available, reasons

    @staticmethod
    def _lane_order(available, sources) -> list[str]:
        """Order model blocks with exactly one reciprocal-weight vote per source."""
        totals: dict[str, float] = {}
        oldest: dict[str, tuple[float, str]] = {}
        for source, row in available.items():
            model = Broker._lane_key(row)[1]
            totals[model] = totals.get(model, 0.0) + 1.0 / sources[source]["weight"]
            age = (sources[source]["queued_at"], source)
            oldest[model] = min(age, oldest.get(model, age))
        models = sorted(totals, key=lambda model: (-totals[model], oldest[model], model))
        return [source for model in models for source in sorted(
            (s for s in available if Broker._lane_key(available[s])[1] == model),
            key=lambda s: (sources[s]["weight"], sources[s]["queued_at"], s))]

    def _new_time_cycle(self, available, policy, now, previous=None, *,
                        preserve_current=False, active_batches=None, reference_cycle=None):
        """Allocate remaining execution time to sources, never to model lanes."""
        previous = previous or {}
        total_used = max(0.0, float(previous.get("total_used", 0.0)))
        remaining = max(0.0, SCHEDULING_HORIZON_SECONDS - total_used)
        weights = {source: float(policy.weight(source) or 1.0) for source in available}
        total_weight = sum(1.0 / weight for weight in weights.values())
        old_sources = previous.get("sources", {})
        sources = {}
        for source, row in available.items():
            used = float(old_sources.get(source, {}).get("used", 0.0))
            budget = used + (remaining / weights[source] / total_weight if total_weight else 0.0)
            if previous and remaining <= 1e-9:
                # An overlong non-preemptive job must not reset the horizon
                # before other ready sources receive their owed turn. A newly
                # ready source gets one indivisible attempt in this case.
                budget = max(budget, old_sources.get(source, {}).get("budget", used + 1e-6))
            sources[source] = {
                "weight": weights[source],
                "queued_at": row["queued_at"] if row["queued_at"] is not None else row["created"],
                "used": used,
                "budget": budget,
            }
        # Preserve accounting for independently completing attempts even when
        # their source disappears from the ready queue. The single-slot
        # dispatcher remains exclusive; this also preserves its future-safe
        # completion accounting seam used by the occupancy regressions.
        for active in (self._active_time_batches if active_batches is None else active_batches).values():
            source = active["lane"][0]
            if source not in sources and source in old_sources:
                sources[source] = dict(old_sources[source], accounting_only=True)
            elif source not in sources and not previous:
                reference = (self._time_cycle or {}) if reference_cycle is None else reference_cycle
                old = reference.get("sources", {}).get(source)
                if old is not None:
                    sources[source] = dict(old, used=0.0, budget=0.0, accounting_only=True)
        current = previous.get("current") if preserve_current else None
        return {
            "started_at": previous.get("started_at", now),
            "signature": self._policy_signature(policy), "total_used": total_used,
            "sources": sources, "order": self._lane_order(available, sources),
            "current": current if current in sources else None,
        }

    @staticmethod
    def _budget_remaining(lane: dict[str, Any]) -> bool:
        return lane["used"] + 1e-9 < lane["budget"]

    def _time_batch_pick(self, candidates, policy: SourcePolicy, now: float,
                         cycle=None, batches=None, *, active_batches=None, reference_cycle=None):
        """Select a weighted source, then its bounded FIFO model turn."""
        if batches is None:
            batches = self._model_batches
        available, reasons = self._model_source_heads(candidates, batches, now)
        if not available:
            return None, cycle, {}
        signature = self._policy_signature(policy)
        existing = (cycle or {}).get("sources", {})
        new_sources = {source for source in available
                       if source not in existing or existing[source].get("accounting_only")}
        current = (cycle or {}).get("current")
        # Keep the established non-preemptive lower-weight admission boundary.
        # A new model in an existing source is NOT a new budget or admission.
        lower_arrival = (cycle is not None and current in existing
                         and any(policy.weight(s) < existing[current]["weight"] for s in new_sources))
        if lower_arrival:
            first = min((s for s in new_sources if policy.weight(s) < existing[current]["weight"]),
                        key=lambda s: (policy.weight(s), available[s]["created"], s))
            current_model = batches[current]["model"]
            cycle = self._new_time_cycle(available, policy, now, cycle, active_batches=active_batches, reference_cycle=reference_cycle)
            cycle["current"] = first
            if self._lane_key(available[first])[1] != current_model and current in available:
                cycle["boundary_source"] = current
        elif cycle is None:
            cycle = self._new_time_cycle(available, policy, now, active_batches=active_batches, reference_cycle=reference_cycle)
        elif cycle.get("signature") != signature:
            cycle = self._new_time_cycle(available, policy, now, cycle, active_batches=active_batches, reference_cycle=reference_cycle)
        elif new_sources:
            cycle = self._new_time_cycle(available, policy, now, cycle, preserve_current=True, active_batches=active_batches, reference_cycle=reference_cycle)
        elif current in existing:
            # A more urgent source that still has budget goes next, not after
            # the whole turn of a source with an endless backlog.
            urgent = [s for s in available if s in existing
                      and existing[s]["weight"] < existing[current]["weight"]
                      and self._budget_remaining(existing[s])]
            if urgent:
                cycle["current"] = min(urgent, key=lambda s: (
                    existing[s]["weight"], available[s]["created"], s))

        boundary = cycle.pop("boundary_source", None)
        selected_source = boundary if boundary in available else cycle.get("current")
        if boundary not in available and (
            selected_source not in available or selected_source not in cycle["sources"]
            or not self._budget_remaining(cycle["sources"][selected_source])
        ):
            selected_source = next((s for s in cycle["order"] if s in available
                                    and self._budget_remaining(cycle["sources"][s])), None)
        if selected_source is None:
            cycle = self._new_time_cycle(available, policy, now, active_batches=active_batches, reference_cycle=reference_cycle)
            selected_source = cycle["order"][0]
        # At a source-local model-turn boundary, finish the same actual-model
        # block across equal-weight sources before changing models.  Source
        # budgets remain the authority: never borrow another source's share or
        # override a lower-weight admission boundary.  Only consider the heads
        # already exposed by each source's finite model-turn rotation.
        if boundary not in available and selected_source == current and current in batches:
            old_model = batches[current].get("model")
            if old_model and self._lane_key(available[current])[1] != old_model:
                weight = cycle["sources"][current]["weight"]
                affinity = [s for s in cycle["order"]
                    if s != current and s in available and s in cycle["sources"]
                    and cycle["sources"][s]["weight"] == weight
                    and self._budget_remaining(cycle["sources"][s])
                    and self._lane_key(available[s])[1] == old_model]
                if affinity:
                    selected_source = affinity[0]
        if boundary not in available:
            cycle["current"] = selected_source
        selected = available[selected_source]
        model = self._lane_key(selected)[1]
        turn = batches[selected_source]
        if model != turn["model"]:
            turn.update(model=model, jobs=0, seconds=0.0)
            turn["order"].remove(model)
            turn["order"].append(model)
        turn["jobs"] += 1
        turn["waiting_since"][model] = now
        source_budget = cycle["sources"][selected_source]
        decision = {
            "mode": "time_batch",
            "reason": "reciprocal source-time budget; " + reasons[selected_source],
            "eligible_sources": sorted(available),
            "active_weights": dict(self._policy_signature(policy)),
            "selected_source": selected_source, "selected_model": model,
            "horizon_seconds": SCHEDULING_HORIZON_SECONDS,
            "time_budget_seconds": round(source_budget["budget"], 6),
            "time_used_seconds": round(source_budget["used"], 6),
            "model_batch": deepcopy(turn),
            "model_batch_limits": {"jobs": MODEL_BATCH_MAX_JOBS,
                                   "execution_seconds": MODEL_BATCH_MAX_SECONDS,
                                   "wait_seconds": MODEL_BATCH_MAX_WAIT_SECONDS},
        }
        return selected, cycle, decision

    @staticmethod
    def _record_time_usage(cycle, lane_key, elapsed, batches=None, finished=None) -> None:
        charged = max(0.0, float(elapsed))
        source = lane_key[0]
        if cycle is not None and source in cycle.get("sources", {}):
            cycle["sources"][source]["used"] += charged
            cycle["total_used"] += charged
        turn = (batches or {}).get(source)
        if turn is not None and turn["model"] == lane_key[1]:
            turn["seconds"] += charged
            if finished is not None:
                turn["waiting_since"][lane_key[1]] = finished

    @staticmethod
    def _forecast_duration(
        lane_key: tuple[str, str], estimates: dict[tuple[str, str], float],
    ) -> float:
        return max(1.0, float(estimates.get(lane_key, FORECAST_DEFAULT_EXECUTION_SECONDS)))

    def _publish_scheduler_snapshot(self) -> None:
        if getattr(self, "_forecast_publication_pending", False):
            return  # Neither a post-selection cycle nor a completion is committed yet.
        anchor = (self.db.execute("SELECT COALESCE(MAX(sequence),0) FROM audit_events").fetchone()[0]
                  if hasattr(self, "db") else None)
        self._scheduler_snapshot = {
            "committed": True, "audit_sequence": anchor,
            "time_cycle": deepcopy(self._time_cycle),
            "duration_estimates": dict(self._duration_estimates),
            "model_batches": deepcopy(self._model_batches),
            "active_time_batches": deepcopy(self._active_time_batches),
            "last": dict(self._last_scheduler_decision)
            if getattr(self, "_last_scheduler_decision", None) else None,
        }

    def _complete_time_batch(self, job_id: str, finished: float) -> None:
        """Charge one completed non-preemptive attempt to its selected lane."""
        active = self._active_time_batches.pop(job_id, None)
        if active is None:
            return
        lane = tuple(active["lane"])
        elapsed = max(0.0, float(finished) - float(active["started"]))
        self._record_time_usage(self._time_cycle, lane, elapsed, self._model_batches, finished)
        previous = self._duration_estimates.get(lane)
        self._duration_estimates[lane] = (
            elapsed if previous is None else ((previous + elapsed) / 2.0)
        )
        self._publish_scheduler_snapshot()

    @contextmanager
    def _claim_transaction(self):
        """Publish scheduler evidence only after claim or completion commits."""
        previous = self._scheduler_snapshot
        rollback_state = deepcopy((self._time_cycle, self._model_batches,
            self._active_time_batches, self._duration_estimates,
            getattr(self, "_last_scheduler_decision", None)))
        self._forecast_publication_pending = True
        try:
            with self.db:
                yield
        except BaseException:
            # SQLite rolled back: do not later republish phantom claims/time
            # charges as committed, or spend a turn that never durably ran.
            (self._time_cycle, self._model_batches, self._active_time_batches,
             self._duration_estimates, self._last_scheduler_decision) = rollback_state
            self._scheduler_snapshot = dict(previous or {}, committed=False)
            raise
        else:
            self._forecast_publication_pending = False
            try:
                self._publish_scheduler_snapshot()
            except Exception as error:
                # Committed jobs must still execute if optional observation
                # publication fails. Never roll back or repeat a real claim.
                self._scheduler_snapshot = dict(previous or {}, committed=False)
                LOGGER.warning(json.dumps({"event": "forecast.publication_failed",
                                           "error_type": type(error).__name__}, sort_keys=True))
        finally:
            self._forecast_publication_pending = False

    def _next(self, allowed_sources: frozenset[str] | None = None, policy: SourcePolicy | None = None):
        # Without policy, retain the durable global FIFO compatibility path.
        # With policy, one time budget per source, then bounded actual-model
        # turns, FIFO within each lane. Without policy global FIFO is unchanged.
        if policy is not None:
            enabled = policy.enabled_sources()
            allowed_sources = enabled if allowed_sources is None else enabled & allowed_sources
        candidates = self._candidates(allowed_sources)
        if not candidates:
            self._last_scheduler_decision = None
            self._publish_scheduler_snapshot()
            return None
        if policy is None:
            selected = candidates[0]
            decision = {
                "mode": "fifo",
                "reason": "oldest queued job",
                "eligible_sources": sorted({row["source"] for row in candidates}),
            }
        else:
            selected, self._time_cycle, decision = self._time_batch_pick(
                candidates, policy, self.clock(), self._time_cycle,
            )
            if selected is None:
                self._last_scheduler_decision = None
                self._publish_scheduler_snapshot()
                return None
        if selected["source"] == "nextcloud":
            decision["nextcloud_priority"] = selected["nextcloud_priority"]
        self._last_scheduler_decision = dict(decision)
        self._publish_scheduler_snapshot()
        return selected

    def queue_paused(self) -> bool:
        with self.lock:
            return bool(self.db.execute("SELECT paused FROM queue_control WHERE id=1").fetchone()[0])

    def set_queue_paused(self, paused: bool) -> dict:
        if not isinstance(paused, bool):
            raise ValueError("paused must be a boolean")
        with self.lock, self.db:
            self.db.execute("UPDATE queue_control SET paused=? WHERE id=1", (int(paused),))
        return {"paused": paused}

    def _unload_if_paused(self) -> None:
        # Serialize resume/claims with unloading; never touch an active attempt.
        with self.lock:
            if not self.queue_paused() or self.db.execute(
                "SELECT 1 FROM jobs WHERE state IN ('running','cancel_requested') LIMIT 1"
            ).fetchone():
                return
            try:
                if self.executor_fence() and not self.reconcile_executor_fence():
                    if not self.whisper_executor or not self.whisper_executor.release_idle(self):
                        return
                self._unload_ollama()
                if self.strata is not None:
                    self.strata.release()
            except Exception:
                # Backend outages must not kill the dispatcher; retry next tick.
                LOGGER.warning("Paused queue GPU unload failed; will retry", exc_info=True)

    def _unload_ollama(self) -> None:
        for model in self.ollama.ps().get("models", []):
            self.ollama.unload(model["name"])
        self._loaded_models_cache = []

    def _strata_ready(self) -> bool:
        if time.monotonic() < self._strata_ready_after:
            return False
        try:
            if self.strata is not None:
                self.strata.loaded()
                return True
        except Exception as error:
            LOGGER.warning("Strata is not ready (%s)", type(error).__name__)
        self._strata_ready_after = time.monotonic() + 30.0
        try:
            self.wol.wake()
        except (OSError, ValueError) as error:
            LOGGER.warning("Strata wake attempt failed (%s)", type(error).__name__)
        return False

    def _run_strata(self, row, profile) -> dict:
        if self.strata is None:
            raise RuntimeError("Strata is not configured")
        self._unload_ollama()
        # Ollama confirms an unload before the memory is really free.
        deadline = time.monotonic() + 30
        while self.ollama.ps().get("models"):
            if time.monotonic() > deadline:
                raise RuntimeError("Ollama did not release the GPU")
            time.sleep(0.25)
        payload = json.loads(row["payload"])
        options = {"num_predict": profile.max_output, **payload.get("options", {})}
        request = {**payload, "model": profile.model, "options": options}
        if row["profile"] != QWEN64_PROFILE:
            return self.strata.run(row["kind"], request, profile.request_timeout_seconds)
        try:
            result = self.strata.describe(request, profile.request_timeout_seconds)
            result["_broker_execution_evidence"] = strata.evidence(self.strata.status(), self.clock())
        except Exception:
            # One bad job may be its own fault; give the server time before the next.
            self._strata_ready_after = time.monotonic() + 300.0
            raise
        return result

    def set_executor_fence(self, request_id, job_id):
        with self.lock, self.db:
            self.db.execute("INSERT INTO gpu_executor_fences VALUES('mainpc-gpu',?,?)",
                            (request_id, job_id))
            self._gpu_fence = {"request_id": request_id, "job_id": job_id}

    def replace_executor_fence(self, request_id, job_id, expected_request_id):
        """Move an existing warm Whisper ownership fence to the next job."""
        with self.lock, self.db:
            cursor = self.db.execute(
                "UPDATE gpu_executor_fences SET request_id=?, job_id=? "
                "WHERE resource='mainpc-gpu' AND request_id=?",
                (request_id, job_id, expected_request_id),
            )
            if cursor.rowcount != 1:
                raise RuntimeError("Whisper warm ownership fence missing")
            self._gpu_fence = {"request_id": request_id, "job_id": job_id}

    def clear_executor_fence(self, request_id):
        with self.lock, self.db:
            self.db.execute("DELETE FROM gpu_executor_fences WHERE resource='mainpc-gpu' AND request_id=?",
                            (request_id,))
            self._gpu_fence = self.executor_fence()

    def executor_fence(self):
        with self.lock:
            row = self.db.execute("SELECT * FROM gpu_executor_fences WHERE resource='mainpc-gpu'").fetchone()
            return dict(row) if row else None

    def reconcile_executor_fence(self):
        fence = self.executor_fence()
        if fence is None:
            return True
        from . import voice_gpu
        if fence["request_id"].startswith((llamacpp.PREFIX, llamacpp_chat.PREFIX)):
            return bool(self.llamacpp_executor and self.llamacpp_executor.reconcile(self, fence))
        if fence['request_id'].startswith(voice_gpu.PREFIX):
            return voice_gpu.reconcile(self, fence)
        if self.whisper_executor and self.whisper_executor.can_release(fence["request_id"]):
            self.clear_executor_fence(fence["request_id"])
            return self.executor_fence() is None
        return False

    def recover_llamacpp_result(self, fence, result):
        """Import a lost exact receipt before releasing its durable identity."""
        with self.lock:
            if self.executor_fence() != fence:
                return False
            row = self.db.execute("SELECT * FROM jobs WHERE id=?", (fence["job_id"],)).fetchone()
            chat = fence["request_id"].startswith(llamacpp_chat.PREFIX)
            expected = (llamacpp_chat.PROFILE, "openclaw", "chat") if chat else (llamacpp.PROFILE, llamacpp.SOURCE, "generate")
            if row is None or (row["profile"], row["source"], row["kind"]) != expected:
                return False
            (llamacpp_chat.validate_result if chat else llamacpp.validate_result)(result)
            if row["state"] in {"completed", "cancelled"}:
                return True
            if row["state"] != "failed":
                return False
            # Explicit retries cannot race this path while its fence exists.
            # Preserve a cancellation requested before the transport failed.
            cancelled = self.db.execute(
                "SELECT 1 FROM audit_events WHERE job_id=? AND attempt_no=? "
                "AND event_type=\'job.cancel_requested\' LIMIT 1",
                (row["id"], row["attempt_count"]),
            ).fetchone()
            with self._claim_transaction():
                self.db.execute("UPDATE jobs SET error=NULL,state=? WHERE id=?",
                                ("cancel_requested" if cancelled else "failed", row["id"]))
                self._finish_execution(row, result, "llama.cpp exact durable receipt recovered; no re-execution")
            return True

    def dispatch_once(self, allowed_sources: frozenset[str] | None = None, policy: SourcePolicy | None = None, drain_check: bool = False) -> bool:
        if policy is None:
            policy = self.source_policy
        with self.lock:
            if drain_check:
                return bool(self.db.execute("SELECT 1 FROM jobs WHERE state IN ('running','cancel_requested') LIMIT 1").fetchone())
            if self.queue_paused():
                self._unload_if_paused()
                return False
            if self.db.execute("SELECT 1 FROM jobs WHERE state IN ('running','cancel_requested') LIMIT 1").fetchone():
                return False
            ready_sources = frozenset(row[0] for row in self.db.execute(
                "SELECT DISTINCT source FROM jobs WHERE state='queued'"))
        enabled = policy.enabled_sources() if policy is not None else ready_sources
        permitted = enabled if allowed_sources is None else enabled & allowed_sources
        if not ready_sources.intersection(permitted):
            # No dispatch is possible. Do not poll an otherwise idle worker at
            # the scheduler tick rate; reconcile a real pending fence at most
            # every five seconds so an idle release still becomes visible.
            if self.executor_fence() and time.monotonic() >= self._idle_fence_probe_after:
                self._idle_fence_probe_after = time.monotonic() + 5.0
                self.reconcile_executor_fence()
            return False
        fence = self.executor_fence()
        if (fence is None and self.whisper_executor
                and self.whisper_executor.allocation_pending()):
            # A resident Whisper model without a durable broker owner is
            # fail-closed: never schedule ASR or Ollama concurrently.
            return False
        fence_blocked = not self.reconcile_executor_fence()
        fence = self.executor_fence()
        if (fence_blocked and self.asr_release_on_llm_demand
                and (ready_sources & permitted) - {ASR_PROFILE}
                and time.monotonic() >= self._asr_release_retry_after):
            # Explicit opt-in policy: yield only our idle, exact fenced owner.
            # Never interrupt inference or unload an unrelated Ollama model.
            self._asr_release_retry_after = time.monotonic() + 5.0
            try:
                if self.whisper_executor and self.whisper_executor.release_idle(self):
                    fence_blocked = False
                    fence = self.executor_fence()
            except Exception as error:
                LOGGER.warning('ASR idle handoff unconfirmed (%s)', type(error).__name__)
        if fence_blocked:
            # A warm Whisper model owns the GPU but can safely serve another
            # queued Whisper job. Non-ASR work remains blocked until the
            # worker's idle monitor confirms unload and the fence clears.
            warm_asr = bool(
                self.whisper_executor
                and self.whisper_executor.can_reuse(self.executor_fence())
                and self.db.execute(
                    "SELECT 1 FROM jobs WHERE source=? AND state='queued' LIMIT 1",
                    (ASR_PROFILE,),
                ).fetchone()
            )
            if not warm_asr:
                return False
            # Filter before scheduling: an older LLM head cannot prevent safe
            # warm ASR reuse while that LLM remains blocked by the fence.
            allowed_sources = permitted & {ASR_PROFILE}
        # Probe outside both the broker mutex and SQLite transaction. Slow
        # private HTTP endpoints must not block submissions/status/cancel.
        with self.lock:
            queued_sources = frozenset(row[0] for row in self.db.execute(
                "SELECT DISTINCT source FROM jobs WHERE state='queued'"))
        if (ASR_PROFILE in queued_sources and ASR_PROFILE in permitted
                and (policy is None or ASR_PROFILE in policy.enabled_sources())):
            asr_ready = False
            if self.whisper_executor and time.monotonic() >= self._asr_ready_after:
                asr_ready = self.whisper_executor.available(self.ollama)
                if not asr_ready:
                    self._asr_ready_after = time.monotonic() + 5.0
                    try:
                        self.wol.wake()
                    except (OSError, ValueError) as error:
                        # A transient broadcast failure must not terminate the
                        # dispatcher or charge an execution attempt. Keep the
                        # same backoff and let ready non-ASR lanes proceed.
                        LOGGER.warning("ASR wake attempt failed (%s)", type(error).__name__)
            if not asr_ready:
                allowed_sources = permitted - {ASR_PROFILE}
        if (PROFILES[QWEN64_PROFILE].executor == strata.EXECUTOR
                and queued_sources & permitted & NEXTCLOUD_SOURCES and not self._strata_ready()):
            # A long backlog must wait for the server, not fail job by job.
            allowed_sources = (permitted if allowed_sources is None else allowed_sources) - NEXTCLOUD_SOURCES
        with self.lock, self._claim_transaction():
            if self.queue_paused():
                return False
            if self.executor_fence() != fence:
                return False
            if self.db.execute("SELECT 1 FROM jobs WHERE state IN ('running','cancel_requested')").fetchone():
                return False
            row = self._next(allowed_sources, policy)
            if not row: return False
            if fence_blocked and row["source"] != ASR_PROFILE:
                # _next may select a non-ASR lane even when an ASR job also
                # exists; warm ownership must never let that job bypass the
                # unresolved GPU fence.
                return False
            now = self.clock()
            attempt_no = int(row["attempt_count"] or 0) + 1
            # A lease covers the server-owned remote deadline, not just a
            # scheduler tick.  That prevents a healthy VLM request from being
            # recovered while its bounded executor call is still active.
            lease_seconds = max(
                float(self.lease_seconds),
                float(PROFILES[row["profile"]].request_timeout_seconds) + (
                    # Switching models happens inside the lease too.
                    315.0 if row["profile"] == QWEN64_PROFILE
                    or PROFILES[row["profile"]].executor == strata.EXECUTOR else 15.0),
            )
            lease_until = now + lease_seconds
            decision = dict(self._last_scheduler_decision or {})
            self.db.execute(
                "UPDATE jobs SET state='running',started=?,lease_until=?,"
                "attempt_count=? WHERE id=?",
                (now, lease_until, attempt_no, row["id"]),
            )
            self.db.execute(
                "INSERT INTO job_attempts(job_id,attempt_no,source,queued_at,"
                "selected_at,started,lease_until,scheduler_mode,selection_reason,"
                "policy_json) VALUES(?,?,?,?,?,?,?,?,?,?)",
                (row["id"], attempt_no, row["source"], row["queued_at"], now, now,
                 lease_until, decision.get("mode", "unknown"),
                 decision.get("reason", "scheduler selected job"),
                 json.dumps(decision, sort_keys=True)),
            )
            self._audit(
                "scheduler.selected", job_id=row["id"], source=row["source"],
                attempt_no=attempt_no, from_state="queued", reason=decision.get("reason"),
                metadata=decision, occurred=now,
            )
            self._audit(
                "job.running", job_id=row["id"], source=row["source"],
                attempt_no=attempt_no, from_state="queued", to_state="running",
                occurred=now, metadata={"lease_until": lease_until},
            )
            if policy is not None:
                self._active_time_batches[row["id"]] = {
                    "lane": self._lane_key(row),
                    "started": now,
                }
                self._publish_scheduler_snapshot()
            interval = PROFILES[row["profile"]].min_interval_seconds
            if interval:
                self.db.execute(
                    "INSERT INTO source_schedules(source,next_allowed) VALUES(?,?) "
                    "ON CONFLICT(source) DO UPDATE SET next_allowed=excluded.next_allowed",
                    (row["source"], now + interval),
                )
            self._refresh_health_cache_locked()
            # Payload is needed only after this job has been durably claimed.
            # Fetching it here keeps the scheduler's full-queue projection
            # payload-free while preserving the exact execution request.
            execution_row = self.db.execute(
                "SELECT * FROM jobs WHERE id=?", (row["id"],)
            ).fetchone()
            if execution_row is None:
                raise RuntimeError("claimed job disappeared before execution")
        try:
            self._execute(dict(execution_row, payload=self.bodies.load(
                execution_row["id"], execution_row["payload"])))
        except Exception as exc:
            with self.lock, self._claim_transaction():
                finished = self.clock()
                error_summary = ("nightly execution failed; no raw executor detail retained"
                                 if row["source"] == nightly_eval.SOURCE else voice.safe_error_summary(exc) if execution_row["kind"] == "transcribe" else bounded_error_summary(exc))
                self._complete_time_batch(row["id"], finished)
                self.db.execute("UPDATE jobs SET state='failed',finished=?,lease_until=NULL,error=? WHERE id=?", (finished, error_summary, row["id"]))
                self.storage.record_terminal_retention(
                    row["id"], row["source"], "failed", finished,
                )
                self.db.execute(
                    "UPDATE job_attempts SET finished=?,outcome='failed',error=? "
                    "WHERE job_id=? AND attempt_no=?",
                    (finished, error_summary, row["id"], attempt_no),
                )
                self._audit(
                    "job.failed", job_id=row["id"], source=row["source"],
                    attempt_no=attempt_no, from_state="running", to_state="failed",
                    reason=error_summary, occurred=finished,
                )
                self._refresh_health_cache_locked()
                self.completed.notify_all()
        try:
            self._unload_if_paused()
        except Exception:
            # A later dispatcher tick retries backend unload without changing
            # the completed job outcome or permitting queued execution.
            pass
        return True

    def _execute(self, row):
        if (self.strata is not None and row["profile"] != voice.voice_cpu.PROFILE
                and PROFILES[row["profile"]].executor != strata.EXECUTOR):
            self.strata.release()  # it fills the whole card
        if row["profile"] == llamacpp_chat.PROFILE:
            if (row["source"] != "openclaw" or row["kind"] != "chat"
                    or self.llamacpp_executor is None
                    or not getattr(self.llamacpp_executor, "chat_enabled", False)):
                raise ValueError("Inkling chat persisted execution contract drift")
            self.wol.wake()
            result = self.llamacpp_executor.run_chat(self, row, 300)
            llamacpp_chat.validate_result(result)
            self._finish_execution(row, result, "queued llama.cpp chat; exact server child exit confirmed")
            self.reconcile_executor_fence()
            return
        if row["profile"] == llamacpp.PROFILE:
            if (row["source"] != llamacpp.SOURCE or row["kind"] != "generate"
                    or self.llamacpp_executor is None):
                raise ValueError("llama.cpp persisted execution contract drift")
            self.wol.wake()
            result = self.llamacpp_executor.run(self, row, 300)
            self._finish_execution(row, result, "one-shot llama.cpp CLI exited; GPU release tracked by durable fence")
            self.reconcile_executor_fence()  # result commits before its custody identity is released
            return
        if row["profile"] == ASR_PROFILE:
            if self.whisper_executor is None:
                raise RuntimeError("ASR executor disabled")
            result = self.whisper_executor.run(self, row)
            self._finish_execution(row, result, "Whisper transcription completed; GPU fence tracked independently")
            return
        profile = self._target_profile(row["profile"], json.loads(row["payload"]))
        if row["profile"] == syncopia_daily.PROFILE:
            payload = json.loads(row["payload"])
            if (row["source"] != syncopia_daily.SOURCE or row["kind"] != "chat"
                    or syncopia_daily.normalize_request(payload) != payload):
                raise ValueError("daily capacity persisted contract drift")
        summary_evidence = None
        if row["profile"] in syncopia_summary.MODELS:
            payload = json.loads(row["payload"])
            if row["source"] != syncopia_summary.SOURCE or row["kind"] != "chat":
                raise ValueError("summary v1 persisted source/kind drift")
            if content_evidence(payload) != (row["input_hash"], row["input_bytes"]):
                raise ValueError("summary v1 persisted input identity drift")
            summary_evidence = syncopia_summary.persisted_contract(self.ollama, row["profile"], payload)
        if profile.executor == "voice":
            if row["profile"] == voice.voice_cpu.PROFILE:
                import base64
                payload = voice.validate(json.loads(row["payload"]), row["profile"])
                result = voice.voice_cpu.execute(base64.b64decode(payload["audio_base64"]), row["id"], profile.request_timeout_seconds)
                self._finish_execution(row, result, "CPU voice adapter call completed")
                return
            self.wol.wake()
            from . import voice_gpu
            with voice_gpu.queued(self, row):
                result = voice.execute(row["profile"], json.loads(row["payload"]), profile.request_timeout_seconds)
            self._finish_execution(row, result, "voice executor call completed")
            return
        self.wol.wake()
        if profile.executor == strata.EXECUTOR:
            result = self._run_strata(row, profile)
            if row["source"] == "openclaw":
                validate_openclaw_result(result, profile.model)
            self._finish_execution(row, result, "Strata call completed")
            return
        nightly_evidence = None
        if row["profile"] in NIGHTLY_PROFILE_NAMES:
            payload = json.loads(row["payload"])
            nightly_eval.normalize_request(payload, row["profile"])
            nightly_evidence = nightly_eval.native_contract(self.ollama, row["profile"], payload["think"], profile.model, payload["options"])
            if nightly_evidence["native_thinking"] != payload["native_thinking"]:
                raise ValueError("native thinking metadata changed since freeze")
        models = self.ollama.ps().get("models", [])
        self._loaded_models_cache = [dict(model) for model in models if isinstance(model, dict)]
        loaded = [m.get("name") for m in models]
        others = [m for m in loaded if m != profile.model]
        reason = (
            "unloaded incompatible model before switch" if others
            else "target already resident" if profile.model in loaded
            else "target model requested"
        )
        ensure_ready = getattr(self.ollama, "ensure_model_ready", None)
        if ensure_ready is not None:
            ready = ensure_ready(
                profile.model,
                keep_alive=f"{profile.keep_alive_seconds}s",
                timeout_seconds=min(300, profile.request_timeout_seconds),
            )
        else:
            # Compatibility seam for injected test/executor adapters. Production
            # OllamaHTTP uses the bounded exclusive switch above.
            for model in others:
                self.ollama.unload(model)
            if not self.ollama.is_ready(profile.model):
                self.ollama.run(
                    "generate",
                    {"model": profile.model, "prompt": "", "keep_alive": f"{profile.keep_alive_seconds}s"},
                )
            wait_ready = getattr(self.ollama, "wait_ready", None)
            ready = (
                wait_ready(profile.model, timeout_seconds=30)
                if wait_ready is not None
                else self.ollama.is_ready(profile.model)
            )
        if not ready:
            raise RuntimeError("target model did not become ready")
        qwen64_before = qwen64_snapshot(self.ollama) if row["profile"] == QWEN64_PROFILE else None
        payload = json.loads(row["payload"])
        options = dict(payload.get("options", {}))
        default_context = profile.default_context or profile.max_context
        options["num_ctx"] = options.get("num_ctx", default_context)
        options["num_predict"] = options.get("num_predict", profile.max_output)
        request = {k: v for k, v in payload.items() if k not in {"model", "keep_alive"}}
        if nightly_evidence is not None:
            request.pop("native_thinking", None)
        if summary_evidence is not None:
            request.pop("summary_contract", None)
        keep_alive, residency_policy = residency.inference_policy(self, profile)
        request.update({"model": profile.model, "stream": False, "options": options,
                        "keep_alive": f"{keep_alive}s"})
        request["_broker_timeout_seconds"] = profile.request_timeout_seconds
        result = self.ollama.run(row["kind"], request)
        if not isinstance(result, dict):
            raise RuntimeError("Ollama returned a non-object response")
        if row["profile"] == QWEN64_PROFILE:
            after = qwen64_snapshot(self.ollama, effective=True)
            result = dict(result, _broker_execution_evidence=qwen64_evidence(qwen64_before, after, sampled_at=self.clock()))
            self._loaded_models_cache = [after]
        if row["profile"] in OPENCLAW_EXECUTOR_PROFILE_NAMES:
            validate_openclaw_result(result, profile.model)
        if row["profile"] in EVALUATION_PROFILE_NAMES:
            validate_evaluation_result(result, profile.model)
        if nightly_evidence is not None:
            context = nightly_eval.resident_context(self.ollama, profile.model, options["num_ctx"], nightly_evidence["model_digest"])
            result = nightly_eval.project_result(result, profile.model)
            result["execution_evidence"] = nightly_eval.project_evidence(
                dict(nightly_evidence, runtime_context_length=context))
        if summary_evidence is not None:
            result = dict(result, execution_evidence=syncopia_summary.execution_evidence(
                self.ollama, row["profile"], payload, result))
        # This receipt field is broker-owned, never backend-supplied.
        result.pop("_broker_residency", None)
        if residency_policy is not None:
            result = dict(result, _broker_residency=residency_policy)
        self._finish_execution(row, result, reason)

    def _finish_execution(self, row, result, reason):
        result_json = json.dumps(result)
        with self.lock, self._claim_transaction():
            state = self.db.execute("SELECT state FROM jobs WHERE id=?", (row["id"],)).fetchone()[0]
            final = "cancelled" if state == "cancel_requested" else "completed"
            finished = self.clock()
            self.db.execute(
                "UPDATE jobs SET state=?,finished=?,lease_until=NULL,switch_reason=?,"
                "payload=CASE WHEN ?='completed' THEN '{}' ELSE payload END,result_json=? "
                "WHERE id=?",
                (final, finished, reason, final, result_json, row["id"]),
            )
            if final == "completed":
                self.storage.record_result(row["id"], row["source"], result, finished)
            else:
                self.storage.record_terminal_retention(
                    row["id"], row["source"], "cancelled", finished,
                )
            attempt_no = self.db.execute(
                "SELECT attempt_count FROM jobs WHERE id=?", (row["id"],)
            ).fetchone()[0]
            self.db.execute(
                "UPDATE job_attempts SET finished=?,outcome=? "
                "WHERE job_id=? AND attempt_no=?",
                (finished, final, row["id"], attempt_no),
            )
            self._audit(
                f"job.{final}", job_id=row["id"], source=row["source"],
                attempt_no=attempt_no, from_state=state, to_state=final,
                reason=reason, occurred=finished,
            )
            self._complete_time_batch(row["id"], finished)
            self._refresh_health_cache_locked()
            self.completed.notify_all()
        if final == "completed":
            self.bodies.discard(row["id"])

    def wait_for_terminal(
        self, job_id: str, timeout_seconds: float, *, hydrate_pending: bool = True,
    ) -> dict | None:
        """Wait for a persisted terminal state; optionally poll state without payload."""
        deadline = time.monotonic() + timeout_seconds
        with self.completed:
            while True:
                if hydrate_pending:
                    job = self.status(job_id)
                else:
                    row = self.db.execute(
                        "SELECT state FROM jobs WHERE id=?", (job_id,)
                    ).fetchone()
                    state = row["state"] if row else None
                    job = self.status(job_id) if state is None or state in {
                        "completed", "failed", "cancelled"
                    } else {"id": job_id, "state": state}
                if job is None or job["state"] in {"completed", "failed", "cancelled"}:
                    return job
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return job
                self.completed.wait(remaining)

    def metrics(self) -> dict:
        snapshot, _ = self._observer_read(lambda db: {
            "queue_depth": db.execute(
                "SELECT count(*) FROM jobs WHERE state='queued'"
            ).fetchone()[0],
            "active": (lambda row: dict(row) if row else None)(db.execute(
                "SELECT id,source,profile,kind,state,created,started,lease_until,attempt_count,retry_count "
                "FROM jobs WHERE state IN ('running','cancel_requested') "
                "ORDER BY started,created,id LIMIT 1"
            ).fetchone()),
        })
        if snapshot is not None:
            self._metrics_cache = {"resource": "mainpc-gpu", **snapshot}
        return {
            **self._metrics_cache,
            "loaded_models": [dict(model) for model in self._loaded_models_cache],
            "storage": self.storage.wal_snapshot(),
            "timestamp": self.clock(),
        }

    def health(self) -> dict:
        """Return a local broker probe without waking or querying MAIN-PC."""
        # Do not touch SQLite or wait for the dispatcher here.  Assignment of
        # the small immutable replacement mapping is atomic under CPython, so
        # this local probe remains available while a large DB transaction runs.
        status = dict(self._health_cache)
        fence = self._gpu_fence
        if fence:
            status["gpu_executor"] = "awaiting_worker_release"
            status["blocked_job_id"] = fence["job_id"]
            if status["active_job_id"] is None:
                status["status"] = "blocked"
        dispatcher = self._dispatcher
        status["dispatcher"] = (dispatcher.snapshot() if dispatcher is not None else {
            "state": "disabled", "alive": False, "restart_required": False,
        })
        if status["dispatcher"]["state"] != "disabled" and (
            not status["dispatcher"]["alive"]
            or status["dispatcher"]["state"] != "running"
        ):
            status["queue_status"] = status["status"]
            status["status"] = "degraded"
        return status


class Dispatcher(threading.Thread):
    def __init__(
        self, broker: Broker, interval=0.25,
        allowed_sources: frozenset[str] | None = None,
        policy: SourcePolicy | None = None,
    ):
        super().__init__(daemon=True, name="broker-dispatcher")
        if broker._dispatcher is not None:
            raise RuntimeError("dispatcher already registered; controlled broker restart required")
        self.broker, self.interval, self.allowed_sources, self.policy, self.stop_event = (
            broker,
            interval,
            allowed_sources,
            policy,
            threading.Event(),
        )
        self.drain_event = threading.Event()
        # Immutable replacement snapshots keep health independent of SQLite and
        # of the mutex held by a failing transaction. No payloads/exc messages.
        self._lifecycle = {
            "state": "starting", "phase": "starting", "changed_at": time.time(),
            "restart_required": False,
        }
        broker._dispatcher = self

    def snapshot(self) -> dict:
        status = dict(self._lifecycle)
        status["alive"] = self.is_alive()
        # Supervise actual liveness, not the admissions-updated DB cache.
        if not status["alive"] and status["state"] == "running":
            status.update(state="stopped", restart_required=True)
        return status

    def _phase(self, phase: str) -> None:
        self._lifecycle = {
            "state": "running", "phase": phase, "changed_at": time.time(),
            "restart_required": False,
        }

    def drain(self) -> None:
        """Stop new claims while the in-flight remote execution finishes.

        A drain is deliberately one-shot: the next dispatch loop that finds the
        in-flight attempt finished resumes claims automatically.  SIGUSR1 (and
        therefore ``systemctl reload``) must never leave the dispatcher stopped
        until a process restart.
        """
        self.drain_event.set()

    def run(self):
        diagnostic = None
        try:
            self._phase("starting")
            self._run_loop()
        except BaseException as error:
            # No loop retry/replacement: a claim/backend outcome may be unknown.
            # Latch before optional diagnostics; never use the failing DB here.
            failure = {
                "state": "failed", "phase": self._lifecycle["phase"],
                "changed_at": time.time(), "restart_required": True,
                "error_type": type(error).__name__,
            }
            self._lifecycle = failure
            self.stop_event.set()
            try:
                # Locations only; do not read source lines, exception text or locals.
                frames = [
                    {"file": Path(frame.f_code.co_filename).name, "line": line,
                     "function": frame.f_code.co_name}
                    for frame, line in traceback.walk_tb(error.__traceback__)
                ]
                diagnostic = json.dumps({
                    "event": "dispatcher.failed", **failure, "frames": frames,
                }, sort_keys=True)
            except BaseException:
                # Even formatting failure must not escape with private context.
                diagnostic = '{"event":"dispatcher.failed","diagnostic":"unavailable"}'
        else:
            self._lifecycle = {
                "state": "stopped", "phase": "stopped", "changed_at": time.time(),
                "restart_required": True,
            }
        # Outside the private exception context. Stdlib handleError may print a
        # sink failure itself, even when Logger.error does not raise. Emitting
        # inside except would chain the original private exception into stderr.
        if diagnostic is not None:
            try:
                LOGGER.error(diagnostic)
            except BaseException:
                # Custom handlers may raise instead of using handleError.
                # Do not trigger threading.excepthook or a second broken sink.
                pass

    def _run_loop(self):
        while not self.stop_event.is_set():
            # With a runtime policy, the effective allowlist and weights come
            # from the reloaded policy file; without one, the env allowlist is
            # used with global FIFO ordering.
            policy = self.policy
            allowed = self.allowed_sources
            self._phase("policy")
            if policy is not None:
                enabled = policy.enabled_sources()
                allowed = enabled if enabled else frozenset()
            self._phase("recover")
            self.broker.recover()
            self._phase("checkpoint")
            self.broker.storage.maybe_checkpoint()
            self._phase("maintenance")
            self.broker.storage.maybe_maintain()
            self._phase("dispatch")
            if self.drain_event.is_set():
                # One-shot drain: the first loop that finds no in-flight attempt
                # resumes claims instead of waiting for a process restart.  A
                # running job keeps the drain flag until it finishes, so the
                # active attempt is never interleaved with a new claim.
                if not self.broker.dispatch_once(allowed, policy, drain_check=True):
                    self.drain_event.clear()
                    self.broker._audit(
                        "dispatcher.resumed",
                        reason="drain finished; no in-flight attempt",
                    )
            else:
                self.broker.dispatch_once(allowed, policy)
            self._phase("wait")
            self.stop_event.wait(self.interval)

