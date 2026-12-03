# Queue dashboard: frontend updates without broker restart

## Boundaries

- `GET /dashboard` serves a file-backed HTML shell; observer unavailable still
  returns HTTP 503 with an explicit unavailable page, not zero counters.
- The browser fetches the unchanged, payload-free `GET /v1/dashboard` JSON.
  Sources, Active jobs, Forecast and initial History rows are rendered in
  `broker/static/dashboard.js` using DOM nodes and `textContent`.
- `GET /v1/history` supplies subsequent keyset pages and the same server-formatted
  History display values. Source controls use the existing POST endpoints.
- Background refresh instead of a `<meta http-equiv=refresh>`: a 30-second timer
  re-fetches `/v1/dashboard` and patches only the DOM (tables, summary, snapshot
  timestamp). `location.reload()` is never the normal path; it survives only as
  the recovery branch for an unavailable shell whose observer came back. The
  timer is cleared while `document.hidden` and restarted (with one immediate
  refresh) on `visibilitychange`, so a closed tab does not poll the broker.
  Before a re-render the script records the window/table scroll offsets and each
  table's sort key plus direction; after it, the scroll offsets are restored and
  the shared sorter re-applies the chosen sort to the replaced rows.
- Durations use one format on both sides of the contract: `mm:ss` below one hour,
  `h:mm:ss` from one hour, identical to `format_duration()` in
  `broker/dashboard.py`. `tests/duration_format_cases.json` holds the shared
  fixture, so the Python and JavaScript helpers cannot drift apart.
- Narrow screens: each table sits in a `.table-scroll` box (`overflow-x: auto`) so
  a wide table scrolls inside its own container instead of panning the whole page.
  Numeric cells use `width: 1%` so they shrink to their content; `@media` queries
  tighten padding/type and hide the least actionable columns (`lease`, `retry`,
  `delayed`, forecast `reason`, history `attempts`). The wide-screen layout is
  unchanged.
- Forecast shows one conditional scenario produced by the broker scheduler,
  with dispatch holds, source schedule boundaries and explicit uncertainty.
  A public view excludes private jobs and cannot prove the global order.
  [Forecast contract and limitations](FORECAST.md).
- The three-click table sorting cycle, source dispatch/admission controls, bulk
  confirmations and history scrolling are retained. No dispatcher, scheduler, policy
  or storage semantics are changed.
- A failed JSON fetch hides the live tables and reports unavailable; stale
  snapshots retain their explicit stale label. JavaScript is required for live
  rows; the unavailable HTML shell remains legible without it.

## Source switch write safety

Dispatch and admission retain the installed icon-only switches and existing
endpoints. Admission stays disabled during admission maintenance. Each control
serializes writes and coalesces rapid clicks to the latest desired value; it
does not create a new backend queue or alter source/global pause semantics.
Only a Boolean response field confirms a save. A malformed response, HTTP/JSON
error or timeout displays an error and stops that flush without automatically
retrying an uncertain write or sending a compensating write. A later fresh
snapshot can reconcile the authoritative state; a new explicit click can retry.

While any source switch write is pending, dashboard refresh cannot replace the
controls. Reads begun before a switch mutation are discarded, including their
errors, even if they finish after the write. Subsequent fresh reads remain
authoritative. Successful saves still use only the switch position, not new
inline status labels. These safeguards are adapted from the historical
source-switches change `c86fbdd`; its old UI is not promoted wholesale.

## Files and validators

The package includes:

- `broker/static/dashboard.html`: normal page structure and column headers.
- `broker/static/dashboard-unavailable.html`: initial HTTP 503 page.
- `broker/static/dashboard.css`: styling, including sortable headers and the
  narrow-screen rules; the wide layout is the default, media queries only tighten.
- `broker/static/dashboard.js`: data loading, background refresh, rendering and controls.
- `broker/table_sort.js`: existing shared sorting code, plus `refreshRows()` and
  `state()` so a table keeps its sort across a row replacement.

`broker/dashboard_assets.py` allows only these named assets under
`/dashboard/assets/<name>`; it is not a filesystem directory server. Every
request checks file mtime (nanoseconds) and size. Unchanged files reuse cached
bytes; inode and ctime also invalidate the cache after replacement or a
same-size copy with preserved mtime.

Asset ETags are content SHA-256 digests, with `Cache-Control: no-cache` and
conditional 304 responses. HTML dependency URLs include the content digest as
`?v=...`. The `/dashboard` validator combines the existing queue/policy/time
validator with all frontend digests: a CSS/JS-only edit invalidates the HTML
validator and changes the dependency URL on the next reload. The JSON endpoint's
validator and response shape are independent of frontend files and unchanged.
Unavailable HTML is `no-store`.

## Updating UI after this backend has been installed

1. Locate the active installation's `broker/static` directory. Edit/copy only the
   HTML/CSS/JS files there, retaining the version placeholders in the HTML.
   This applies equally to a source checkout and an unpacked installed wheel.
2. Prefer writing each new file beside its destination and atomically renaming it
   into place. Do not update a file in place while it is being read. For changes
   spanning files, keep old/new interfaces compatible during replacement.
3. Reload `/dashboard` to load changed JavaScript/HTML/CSS. The JSON-only
   30-second background refresh does not reload an already executing script.
   Changed assets are re-read by the existing HTTP server, including after
   conditional requests. Do not restart or drain the broker for a frontend-only
   update; do not click Resume or change source controls as part of deployment.
4. Roll back UI by restoring the previous asset bytes; reload the page again.

This implementation itself changes Python HTTP routing and needs a one-time
normal backend rollout before frontend-only hot updates are available.
Deploying or restarting production is outside this code change.

## Verification

```sh
python3 -m unittest discover -s tests
node tests/dashboard_dom.cjs
```

`tests/test_dashboard_assets.py` edits temporary HTML/CSS/JS while reusing one
HTTP server, checks mtime/size caching and ETag invalidation, verifies unchanged
JSON and queued/running job state, and keeps an actual dispatch attempt blocked
during a UI edit before letting that same attempt complete once.
`tests/dashboard_dom.cjs` executes the shipped HTML, dashboard script and shared
sorter against a small DOM shim (no npm dependency). It checks columns, sorting
and reset, initial/appended history, timestamps, policy writes, maintenance,
unavailable/stale states and fetch-failure recovery, and additionally covers the
new contract: the mm:ss/h:mm:ss duration table (shared with Python through
`tests/duration_format_cases.json`), no `http-equiv` meta refresh, a 30-second
timer, the visibility pause/resume, and sort plus scroll preservation across a
render tick. It also exercises malformed switch responses, single-flight/latest
intent coalescing, disabled admission and overlapping stale reads/errors, using
synthetic HTTP responses only. The unittest wrapper skips only this DOM check when Node is
unavailable; Node is not a runtime requirement.

A real-browser check (headless Chromium over CDP, no npm dependency) is not part
of the suite; `scripts/dashboard_browser_fixture.py` starts the real HTTP routes
over a temporary seeded queue for interactive or scripted layout checks, and
accepts `--assets-dir` to serve a previous revision for a before/after measure.

### Operational model identity

History and Active jobs expose scalar model identity, not payloads or result
bodies. `requested_model` is the job override (otherwise the profile default);
`observed_model` is the backend result's top-level string `model`, when retained.
The display `model` prefers observed identity, then requested identity.
`model_identity_source` distinguishes `observed`, `requested`, and
`profile_default`. Forecast remains a prediction of the requested target, so a
backend that reports a different canonical model can legitimately differ from
history. Source and profile remain independent job metadata.

Legacy or storage-compacted jobs with no surviving identity fall back to the
profile default; this does **not** prove which model executed. Malformed or
non-string historical identity is ignored. No schema changes or backfills are
required. History scalar extraction is limited to the selected page (maximum
30 rows), retaining indexed keyset pagination and public-storage filtering;
large retained JSON values still incur parsing cost within that bounded page.

## Bounded observation

Counters use covering metadata indexes; history is paged and reads model
identity scalars only. Observers use separate read-only WAL snapshots and do
not wait for the dispatch lock. Hidden tabs suppress refreshes; concurrent
refreshes are serialized and history pagination survives a background update.
Historical source discovery still scans metadata; initial index building is
not a read-only operation and should be rehearsed separately before rollout.
Private deployment manifests and benchmark payloads are not documentation fixtures.
