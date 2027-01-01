# Storage: limits, retention, producer-owned results

Requests and answers are stored in the broker database; bodies over 64 KiB are
compressed files in `<db>.bodies/`. They are removed after a while. A producer may
also keep its data itself and let the broker drop its copies after a confirmed
save.

## Retention

A finished job drops its request at once, because it cannot be repeated. Failed and
cancelled jobs keep the request while they can be retried. By default bodies go
after 7 days and the rest of the job (ids, state, times, hashes, error) after 90.
What then remains is a small record of ids and hashes, which still recognises a
repeated submission; it expires too.

Settings of a source in the policy file:

| Setting | What it limits |
| --- | --- |
| `retention_enabled` | `false` keeps everything |
| `unacked_terminal_retention_seconds` | Results without a confirmed save |
| `acked_body_retention_seconds` | Results with one |
| `failed_cancelled_retention_seconds` | Requests of failed and cancelled jobs |
| `metadata_retention_seconds` | The rest of the job |
| `receipt_retention_seconds`, `tombstone_retention_seconds` | Receipts and the last small record |
| `inline_budget_bytes` | Bodies of finished jobs of the source, 128 MiB by default |

New jobs are refused when finished jobs of the source exceed its budget, when all
of them together exceed 768 MiB, or when less than 2 GiB or 5% of the disk would
stay free. Queued and running jobs do not count towards the budgets and are never
removed. Repeating an accepted submission works even then.

Cleaning runs between jobs in small steps, at most once a minute. The database file
shrinks only if it was created with `auto_vacuum=INCREMENTAL`. WAL checkpoints are
`PASSIVE`; the broker never runs `TRUNCATE` or a full `VACUUM`.
`GET /v1/storage/health` shows sizes, limits and the last checkpoint.

Older releases can use the same database: added tables and columns do not disturb
them.

## Producer-owned results

Used when the source has `producer_storage_enabled=true` and the job comes with
`producer_storage`. All calls about such a job, including reading and cancelling,
need `Authorization: Bearer …` with the token from `BROKER_STORAGE_TOKEN_FILE`.
Without that file they answer 503. Create it on the host with mode `0600`; the
token is never logged.

Add this to `POST /v1/jobs`:

```json
{
  "producer_storage": {
    "producer_attempt_id": "attempt-1",
    "input": {
      "mode": "producer_owned",
      "storage_ref": "producer://inputs/object-42",
      "content_hash": "sha256:…",
      "byte_size": 123
    },
    "result": {"mode": "producer_owned", "schema_version": "result-v1"}
  }
}
```

The hash and the size are those of the `payload` as the broker stores it: UTF-8 JSON
with sorted keys and compact separators. The modes are `producer_owned`, `hybrid`
and `broker_temporary`.

Repeat a submission with exactly the same data to get the same job, also after the
source settings have changed. Another profile, kind or attempt under the same
`external_id`, or leaving `producer_storage` out, is an error.

After saving the result and reading it back, confirm it with
`POST /v1/jobs/{id}/ack`:

```json
{
  "job_id": "broker-job-id",
  "producer": "olya-vision",
  "producer_attempt_id": "attempt-1",
  "storage_ref": "olya://vision/object/42/result/sha256-…",
  "result_hash": "sha256:…",
  "result_bytes": 123,
  "schema_version": "result-v1",
  "persisted_at": "2026-09-05T04:00:00Z"
}
```

`producer` is the source. `storage_ref` must not contain a query, a fragment or
credentials. The same confirmation returns the same receipt. A different one gives
409 `ack_conflict`, and the broker keeps its copy.

- `GET /v1/jobs/{id}/status` shows the hashes, sizes and state without the content.
- `GET /v1/jobs/{id}/receipt` returns the receipt after a lost answer.
- `POST /v1/jobs/{id}/input-received` confirms the input in the same way.

## Removing confirmed results

Results are removed after a confirmed save only if the source has
`producer_storage_enabled=true`, `ack_required=true`, `compaction_enabled=true` and
`legacy_result_fallback=false`. `ack_required` and `legacy_result_fallback` must also
have had these values when the job was accepted, so changing them does not touch
older results. Unconfirmed
and disputed results stay.

This happens by itself in two steps: a result is marked, and after
`quarantine_grace_seconds` removed. To do it by hand, call
`POST /v1/maintenance/compact` with `source` and `operation`: `preview`,
`quarantine` or `compact`; the last two need `"confirm": true`. One call handles up
to `limit` jobs (100) and `max_bytes` (16 MiB, at most 64 MiB).
