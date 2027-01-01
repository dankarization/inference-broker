# Running the queue

## Who goes next

Without a source policy the queue is first in, first out. With a policy each
source gets a share of every hour of work, in inverse proportion to its weight:
`(1 / weight) / sum(1 / weight)` over the sources that have jobs. Weight 1 gets
seven times more than weight 7. More models do not give a source more time.

Inside a source, jobs for the same model run together, oldest first. The next model
gets its turn when the current one has

- started 10 jobs,
- used 300 seconds, or
- kept another model waiting for 600 seconds,

or has no jobs left. When a turn ends, another source with the same weight may
continue with the loaded model if it still has time. New Nextcloud uploads go
before older files of that source.

A running job is never interrupted, so these numbers are not a promise of when a
job starts. Its full time is charged to its source.

## Stopping and closing

| What | How | Effect |
| --- | --- | --- |
| Pause the queue | button, `POST /v1/queue/pause` | Jobs are accepted, none start; survives a restart; the model is unloaded |
| Pause a source | button, `/v1/sources/{name}/dispatch` | The same for one source |
| Close admission of a source | button, `/v1/sources/{name}/admission` | New jobs and retries get 403, queued ones run |
| Close admission for everyone | `POST /v1/maintenance/admission` | The same for all sources |
| Drain | `systemctl --user reload ollama-inference-broker.service` | Start nothing until the running job has finished, then go on |

Nothing here interrupts a running job. Repeating an already accepted submission
and reading results work in every mode.

`/v1/maintenance/admission` needs the storage token and the SHA-256 of the current
policy file, so that it cannot overwrite someone else's change:

```json
{"enabled":true,"expected_sha256":"…"}
```

## Dashboard and forecast

`/dashboard` shows sources, running jobs, the forecast and history. It refreshes
every 30 seconds while the tab is visible. Old data is marked as stale; when the
broker cannot read the database the page says so instead of showing zeros.

The model column shows what the backend reported, otherwise what was requested,
otherwise the model of the profile. The last one does not prove which model ran.
Old jobs whose profile is gone show a model only if the request or the answer
named it.

The page files in `broker/static` and `broker/table_sort.js` are read again when
they change; a reload of the page is enough.

The forecast runs the real scheduler on a read-only copy of the queue and lists up
to 20 next jobs. Durations are estimates, and new jobs can change the order. It
stops where a source has to wait for its interval, and shows a pause or a GPU fence
in `dispatch_holds`. Without the storage token it leaves out private jobs, so it is
not the real global order.

## History and metrics

Every state change is a row in `audit_events`, every run a row in `job_attempts`,
without requests or answers. `GET /v1/analytics` gives per source and time window:
counts, queue wait, run time, total time (average, p50, p95, maximum), throughput,
success rate and the share of selections.

Jobs of removed profiles and sources stay in all of these views.

## Hourly Telegram report

`ollama-inference-broker-report.timer` sends a report for the previous full hour
(Asia/Tbilisi). It reads the database and the policy, checks the service and Ollama
and never starts a model. Put the target in
`~/.config/ollama-inference-broker/report.env` (see `config/report.env.example`);
the bot token comes from the OpenClaw configuration.

An hour is sent once. If the connection breaks during sending, the report is marked
`uncertain` and not repeated. `--manual-key` sends it again on purpose.

```sh
systemctl --user enable --now ollama-inference-broker-report.timer
systemctl --user list-timers ollama-inference-broker-report.timer --all
```

## When `/healthz` answers 503

`/healthz` does not touch the database or the GPU machine. `dispatcher.state` is
`running`, `disabled` (dispatch is switched off by configuration), `starting`,
`failed` or `stopped`.

After an unexpected internal error the dispatcher stops and does not start again by
itself: the job it was running may still run on the GPU machine. The log has one
`dispatcher.failed` record with the place of the error and no private data.

1. Pause the queue.
2. Make sure on the GPU machine that the old request is not running.
3. Restart the broker. The interrupted job becomes `failed` with the outcome
   `lease_expired` when its lease runs out; it is not repeated by itself.
4. Check for a second copy of that job in the queue and cancel it if you do not
   need it, then resume.

Do not put an old copy of the database over a newer one: finished jobs would run
again.
