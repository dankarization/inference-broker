# Dispatcher lifecycle: failure containment and operator recovery

## Scope

This is **fail-closed supervision**, not automatic recovery of remote work.
The single existing dispatcher still selects all jobs using the native queue,
source policy, weights/FIFO, allowlist, durable global pause, drain and fences.
There is no second scheduler, gate, periodic replacement or retry loop.

A lifecycle exception (policy reload, recover, checkpoint, maintenance, dispatch,
or drain audit) terminates this dispatch thread. It latches a process-local
failure, sets its stop event and emits one structured `dispatcher.failed` ERROR
record. The record includes phase, error class, timestamp and traceback frame
locations. Exception messages, source lines, local variables, inputs and results
are deliberately omitted. Diagnostics are prepared defensively and emitted only
AFTER leaving the private exception handler. A custom logging handler failure is
contained; stdlib handleError can report its own sink error, but has no original
private exception context to chain into stderr. Global logging safeguards are
unchanged. The failure boundary does not use SQLite: the DB may
be precisely the broken dependency. Registration allows one Dispatcher per
Broker; replacement requires a controlled broker/process restart.

No attempts, leases, states, queue controls, source policy or payloads are
rewritten by the failure handler. Existing native expired-lease recovery remains
fail-closed: expired running/cancel_requested attempts become failed with
`outcome=lease_expired`, preserving payload and attempt/retry/requeue counts.
They are NOT automatically requeued. Ordinary backend execution failures still
use the pre-existing terminal failure handling.

## Local health contract

`GET /healthz` never queries SQLite, acquires the broker mutex, wakes a host,
or makes executor calls. Existing queue fields stay cached. Its new
`dispatcher` object is derived from lifecycle state **and actual is_alive()**,
not the admissions-updated queue timestamp:

* No registered dispatcher (intentional admission-only mode):
  `state=disabled,alive=false,restart_required=false`; HTTP 200.
* Running thread, including paused/drained/idle or waiting on bounded inference:
  `state=running,alive=true`; HTTP 200. `phase` identifies the current
  operation, `changed_at` its transition timestamp.
* Registered but not started: `state=starting`; HTTP 503.
* Failed/exited/stopped registered thread: `state=failed|stopped`,
  `restart_required=true`; HTTP 503. Top-level `status=degraded`;
  `queue_status` preserves the original ready/busy/blocked queue observation.
  Failure state includes `error_type`, not the private exception message.

HTTP remains available for inspection and the native pause/cancel APIs.
Admissions cannot mask dispatcher death. No assertion about GPU idleness,
request completion or progress is inferred from thread liveness or phase age.
A genuinely hung but still alive thread is outside this patch's detector;
there is deliberately no timeout-triggered duplicate worker or request.

## Operator-only recovery (requires separate authorization)

1. Verify deployment source pins, process, DB path and uncertain job identity.
2. Use existing `POST /v1/queue/pause {"paused":true}`; verify durable paused=1.
   This does not interrupt an already active remote request.
3. Preserve owner-only consistent SQLite backup using SQLite backup API, plus
   custody metadata/hashes and journal evidence. A bare DB copy without its
   live WAL is not a consistent backup.
4. Obtain host-side evidence that no old backend request/runner is active;
   `/api/ps models=[]` alone is insufficient. Its historical outcome may still
   be unknown. Do not retry/re-admit the uncertain job.
5. Confirm the uncertain lease is expired (or wait paused for its deadline;
   never edit it). Only with explicit authority, restart the broker once, paused.
   Verify new process/thread, failed/lease_expired original attempt, unchanged
   attempt/retry/requeue counters, custody hashes, and no new claims.
6. Reconcile queued exact-content duplicates before any separate Resume
   decision. Verify retained source controls/fences. Observe the native next
   claim and completion after Resume.

On receipt mismatch leave paused, preserve evidence and investigate; no restart
loop. Roll back code only via separately authorized paused/idle deployment.
Never restore an old DB over new attempts after Resume: that can create replay.
No automatic process exit was added, so systemd Restart=on-failure cannot turn
this failure boundary into unattended recovery.

## Existing API for an unattempted duplicate

There is no native individual-job temporary hold endpoint. Global pause or
per-source dispatch pause also holds other work. A targeted terminal cancellation
is available without new code:

```sh
# Authorized operator only; verify paused=1, queued, attempts=0 and saved custody.
curl --fail-with-body --max-time 10 -H 'Content-Type: application/json' \
  -d '{}' \
  "$BROKER_URL/v1/jobs/$DUPLICATE_JOB_ID/cancel"
```

Set BROKER_URL and DUPLICATE_JOB_ID to the verified deployment and identity.
Producer-storage jobs require the existing Storage bearer authorization.
For the queued branch, `Broker.cancel` sets state=cancelled and finished,
records terminal retention and an audited queued->cancelled transition, without
creating an attempt or altering payload/correlation identity. Confirm HTTP 200,
cancelled, attempt/retry/requeue=0/0/0, empty attempts, unchanged custody hashes,
`job.cancelled`, and no selection/running event. Cancellation does NOT establish
the original job's remote outcome and must never be applied as proof it did not
execute.

Retention may later compact a cancelled input, so save the consistent backup and
identity first; inspect the native retention deadlines. Cancellation is not a
permanent deduplication key across different producer identities. Explicit retry
would requeue it and is outside this recovery. Retry is not a safe rollback of
the duplicate cancellation. The command above documents a contract, not an
instruction to cancel a job or change any paused controls.

## Separate, not included: nextcloud-alt10 admission idempotency

Admission validation accepts both members of `NEXTCLOUD_SOURCES`, but four strict
admission/tombstone/collision predicates enumerate only `nextcloud`.
A separate bounded change should reuse `NEXTCLOUD_SOURCES` in those predicates,
with tests for same-key exact replay, input/profile/kind/item mismatch,
producer-storage and retained tombstone behavior, and concurrent admissions.
Keep source-local identity and existing priority behavior unchanged.

This will NOT deduplicate jobs with different external_id/source_item_id despite
byte-identical input. Cross-identity content
deduplication is a distinct producer identity/semantics decision, not a lifecycle
fix or a new queue/gate.

## Verification

`tests/test_dispatcher_lifecycle.py` uses fake inference/WOL and private local
SQLite fixtures. It covers both P1 logging sink failures (throwing Handler.emit and ordinary
StreamHandler.write/handleError), diagnostic preparation failure, lifecycle
seams, BaseException/audit failure, 503
health despite new admissions, startup/stop liveness, durable pause, source
controls, failure to commit both completion and fallback failure, operator
paused recovery without replay, and the unchanged queued cancel API.
