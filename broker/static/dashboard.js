"use strict";

const byId = id => document.getElementById(id);
// Bound network stalls too; serialization must not freeze forever on a lost response.
const readOptions = () => ({cache: 'no-cache',
  ...(typeof AbortSignal !== 'undefined' && AbortSignal.timeout ? {signal: AbortSignal.timeout(10000)} : {})});
const display = value => value == null ? '—' : String(value);

function cell(value, compact = false, sortValue = null) {
  const td = document.createElement('td');
  td.textContent = display(value);
  if (compact) td.className = 'compact';
  if (sortValue != null) td.setAttribute('data-sort-value', sortValue);
  return td;
}

function timestamp(element, value) {
  if (value == null) { element.textContent = '—'; return element; }
  const date = new Date(value * 1000);
  const parts = Object.fromEntries(new Intl.DateTimeFormat('en-GB', {
    timeZone: 'Asia/Tbilisi', year: 'numeric', month: '2-digit', day: '2-digit',
    hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23', timeZoneName: 'longOffset'
  }).formatToParts(date).map(part => [part.type, part.value]));
  const offset = parts.timeZoneName.replace('GMT', 'UTC');
  element.textContent = `${parts.year}-${parts.month}-${parts.day} ${parts.hour}:${parts.minute}:${parts.second} ${offset} (Asia/Tbilisi)`;
  element.title = `${date.toISOString().replace('.000Z', 'Z')} (epoch ${value})`;
  element.setAttribute('data-sort-value', value);
  return element;
}

function duration(value) {
  if (value == null) return '—';
  // Same contract as broker/dashboard.py:format_duration — one format for
  // every duration, mm:ss below one hour and h:mm:ss above it.
  const total = Math.max(0, Math.trunc(Number(value)));
  const seconds = String(total % 60).padStart(2, '0');
  const minutes = Math.floor(total / 60);
  return minutes < 60 ? `${String(minutes).padStart(2, '0')}:${seconds}` :
    `${Math.floor(minutes / 60)}:${String(minutes % 60).padStart(2, '0')}:${seconds}`;
}

function row(cells) {
  const tr = document.createElement('tr');
  cells.forEach(td => tr.append(td));
  return tr;
}

function fillBody(id, rows, columns, empty = 'None') {
  const body = byId(id);
  if (!rows.length) {
    const td = cell(empty); td.colSpan = columns;
    const tr = row([td]); tr.setAttribute('data-sort-ignore', ''); rows = [tr];
  }
  body.replaceChildren(...rows);
}

function selectCell(source, field, value, options, label, disabled = false) {
  if (value == null) return cell(null);
  const td = cell(null, false, typeof value === 'boolean' ? Number(value) : value);
  td.textContent = '';
  const form = document.createElement('form');
  form.className = field + '-form'; form.dataset.source = source;
  const select = document.createElement('select'); select.name = field;
  select.setAttribute('aria-label', label + source); select.disabled = disabled;
  options.forEach(([key, text]) => {
    const option = document.createElement('option'); option.value = String(key);
    option.textContent = text; option.selected = String(key) === String(value);
    select.append(option);
  });
  select.value = String(value);
  const feedback = document.createElement('span'); feedback.className = field + '-feedback';
  feedback.setAttribute('aria-live', 'polite'); form.append(select, feedback); td.append(form);
  return td;
}

// A refresh must not detach controls while writes are pending, nor apply a
// snapshot/error from a read that began before the latest switch mutation.
let pendingSwitches = 0;
let switchRevision = 0;

function toggleCell(source, field, value, label, disabled = false, requestField = field, resultField = field) {
  if (typeof value !== 'boolean') return cell(null);
  const td = cell(null, false, typeof value === 'boolean' ? Number(value) : value);
  td.textContent = '';
  td.className = 'switch-cell';
  const button = document.createElement('button');
  button.type = 'button';
  button.className = 'switch';
  Object.assign(button.dataset, {source, field, requestField, resultField, value: String(Boolean(value))});
  button.setAttribute('role', 'switch');
  button.setAttribute('aria-checked', String(Boolean(value)));
  button.setAttribute('aria-label', label + source);
  button.title = label + source;
  button.disabled = disabled;
  const feedback = document.createElement('span');
  feedback.className = field + '-feedback';
  feedback.setAttribute('aria-live', 'polite');
  td.append(button, feedback);
  return td;
}

function bulkCell(source, states) {
  const sortValue = `${String(states.queued).padStart(5, '0')},${String(states.failed).padStart(5, '0')}`;
  const td = cell('', false, sortValue);
  [['queued/cancel', states.queued, 'Cancel queued'], ['failed/retry', states.failed, 'Retry failed']]
    .forEach(([action, count, label]) => {
      const button = document.createElement('button'); button.className = 'bulk-action';
      Object.assign(button.dataset, {source, action, count: String(count)});
      button.disabled = !count; button.textContent = `${label} (${count})`; td.append(button);
    });
  const feedback = document.createElement('span'); feedback.className = 'bulk-feedback';
  feedback.setAttribute('aria-live', 'polite'); td.append(feedback);
  return td;
}

function historyRow(item) {
  const tr = row([cell(item.source), cell(item.weight), cell(item.model),
    cell(item.model_turn_display, false, item.model_turn_seconds),
    cell(item.id, true), cell(item.profile), cell(item.state),
    cell(item.finished_display, true, item.finished), cell(item.attempt_count, true)]);
  tr.dataset.historyId = item.id;
  return tr;
}

function renderDashboard(data) {
  const observation = data.observation || {state: 'live'};
  const error = byId('dashboard-error'), live = byId('dashboard-live');
  timestamp(byId('snapshot-timestamp'), data.timestamp ?? observation.observed_at);
  if (observation.state === 'unavailable') {
    setLive(false);
    document.title = 'Inference broker queue unavailable';
    error.textContent = 'Dashboard data unavailable: ' + (observation.reason || 'observer read failed') + '.';
    return false;
  }
  // An unavailable HTML shell can recover if the observer recovered between
  // the HTML and JSON requests. Reload once to obtain the full live shell.
  // Stop the background timer first: the loaded document is about to be
  // replaced, and a paused timer cannot queue another reload before it is.
  if (!live) { pauseRefreshTimer(); window.location.reload(); return false; }
  byId('maintenance').hidden = !data.maintenance;
  byId('stale').hidden = observation.state !== 'stale';
  byId('stale').textContent = 'Showing stale data: ' + (observation.reason || 'database observer read unavailable') + '.';
  const overall = data.overall;
  byId('summary').textContent = `Completed: ${overall.states.completed} total · ${overall.completed_last_hour} last hour · ${overall.completed_last_24_hours} last 24 hours.`;
  const sources = [...data.sources].sort((a, b) => {
    const aw = a.scheduler.weight, bw = b.scheduler.weight;
    return (aw == null) - (bw == null) || (aw ?? 0) - (bw ?? 0) ||
      a.source.localeCompare(b.source, undefined, {sensitivity: 'base'});
  });
  fillBody('sources-body', sources.map(item => {
    const s = item.scheduler, states = item.states;
    return row([cell(item.source),
      selectCell(item.source, 'weight', s.weight, Array.from({length: 10}, (_, i) => [i + 1, String(i + 1)]), 'Weight for '),
      ...['queued', 'running', 'lease', 'retry', 'delayed', 'failed', 'cancelled', 'completed'].map(key => cell(states[key])),
      cell(item.completed_last_hour), cell(item.completed_last_24_hours),
      toggleCell(item.source, 'admission', s.admission_allowed, 'Admission for ', data.maintenance, 'allowed', 'admission_allowed'),
      toggleCell(item.source, 'enabled', s.enabled, 'Dispatch enabled for '),
      bulkCell(item.source, states)]);
  }), 15);
  fillBody('active-body', data.active_jobs.map(item => row([
    cell(item.source), cell(item.weight), cell(item.model), cell(item.id, true), cell(item.state),
    timestamp(cell(null), item.started), timestamp(cell(null), item.lease_until),
    cell(item.attempt_count, true), cell(item.retry_count)])), 9);
  const pause = byId('queue-pause');
  pause.dataset.paused = String(Boolean(data.queue_paused));
  pause.textContent = data.queue_paused ? 'Resume queue' : 'Pause queue';
  byId('queue-pause-status').textContent = data.queue_paused ? 'Paused — active job finishes before GPU unload; new jobs may enqueue.' : '';
  const forecast = data.forecast;
  byId('forecast').hidden = !forecast;
  if (forecast) {
    byId('forecast-error').hidden = !forecast.unavailable;
    byId('forecast-live').hidden = Boolean(forecast.unavailable);
    byId('forecast-error').textContent = 'Forecast unavailable: ' + (forecast.reason || 'observer read failed') + '.';
    byId('current-model').textContent = display(forecast.current_model);
    byId('contingency').textContent = forecast.contingency || '';
    const scenario = forecast.conditional_scenario;
    let basis = 'Read-only projection — not a promise of dispatch time or order';
    if (scenario) {
      basis = 'Conditional scenario: all currently eligible sources';
      if (scenario.stop_reason === 'source_schedule_recheck_required') basis += '; stops at source schedule boundary';
    }
    byId('forecast-basis').textContent = basis;
    const holds = forecast.dispatch_holds || [];
    byId('forecast-holds').textContent = holds.join('. ');
    byId('forecast-holds').hidden = holds.length === 0;
    const selections = scenario ? scenario.next_selections : forecast.next_selections;
    fillBody('forecast-body', (selections || []).map(item => row([
      cell(item.source), cell(item.weight), cell(item.model), cell(item.job_id), cell(item.profile),
      cell(item.mode), cell(item.reason, true), cell(duration(item.wait_seconds), false, item.wait_seconds)])), 8,
      'No eligible selections in this snapshot');
  }
  // Once paging begins, keep this historical snapshot stable until reload.
  // Periodic queue refresh must not discard rows or invalidate an in-flight cursor.
  if (!historyPaged) {
    const history = data.history || [];
    fillBody('history-body', history.map(historyRow), 9);
    const last = history[history.length - 1];
    byId('history-sentinel').dataset.cursor = last ? `${last.finished}:${last.id}` : '';
  }
  bindTables();
  bindControls();
  setLive(true);
  return true;
}

function setNotice(id, text) {
  const node = byId(id);
  if (!node) return;
  node.textContent = text || '';
  node.hidden = !node.textContent.trim();
}

function setLive(available) {
  const live = byId('dashboard-live');
  if (live) live.hidden = !available;
  const error = byId('dashboard-error');
  if (error) error.hidden = available || !error.textContent.trim();
  if (available) document.title = 'Inference broker queue';
}

// Every refresh replaces the rows, so each table must re-apply the sort the
// operator chose. The shared sorter keeps that key/direction per table, so an
// existing handle is reused (no duplicate click handlers) and a new table is
// bound once.
function bindTables() {
  document.querySelectorAll('table').forEach(table => {
    const sort = table._tableSort || TableSort.bind(table);
    sort.refreshRows();
  });
}

function scrollBoxes() { return [...document.querySelectorAll('.table-scroll')]; }

function captureView() {
  return {
    x: window.scrollX || 0,
    y: window.scrollY || 0,
    boxes: scrollBoxes().map(box => box.scrollLeft || 0)
  };
}

function restoreView(view) {
  if (!view) return;
  scrollBoxes().forEach((box, index) => { box.scrollLeft = view.boxes[index] || 0; });
  if (window.scrollTo) window.scrollTo(view.x, view.y);
}

function bindPolicySelect(form, field, requestField = field, resultField = field) {
  const select = form.elements[field], feedback = form.querySelector('.' + field + '-feedback');
  let saved = select.value, desired = saved, saving = false;
  const flush = async () => {
    if (saving) return;
    saving = true;
    while (desired !== saved) {
      const value = desired;
      feedback.className = field + '-feedback'; feedback.textContent = 'Saving…';
      try {
        const response = await fetch('/v1/sources/' + encodeURIComponent(form.dataset.source) + '/' + field, {
          method: 'POST', headers: {'Content-Type': 'application/json'},
          body: JSON.stringify({[requestField]: field === 'weight' ? Number(value) : value === 'true'})
        });
        const result = await response.json();
        if (!response.ok) throw new Error(result.error || 'save failed');
        saved = String(result[resultField]);
        if (desired === value) { select.value = saved; feedback.textContent = 'Saved'; }
      } catch (error) {
        if (desired === value) {
          select.value = saved; feedback.className = field + '-feedback error';
          feedback.textContent = error.message || 'Save failed'; break;
        }
      }
    }
    saving = false;
  };
  select.addEventListener('change', () => { desired = select.value; flush(); });
}

function bindToggle(button) {
  const field = button.dataset.field, requestField = button.dataset.requestField, resultField = button.dataset.resultField;
  const feedback = button.parentElement.querySelector('.' + field + '-feedback');
  let saved = button.dataset.value === 'true', desired = saved, saving = false;
  const paint = value => {
    button.setAttribute('aria-checked', String(value));
    button.dataset.value = String(value);
    button.parentElement.setAttribute('data-sort-value', Number(value));
  };
  const flush = async () => {
    if (saving) return;
    saving = true;
    pendingSwitches++; switchRevision++;
    try {
      while (desired !== saved) {
        const value = desired;
        // Preserve the current UI: only the switch position signals success.
        if (feedback) { feedback.textContent = ''; feedback.className = field + '-feedback'; }
        try {
          const response = await fetch('/v1/sources/' + encodeURIComponent(button.dataset.source) + '/' + field, {
            ...readOptions(), method: 'POST', headers: {'Content-Type': 'application/json'},
            body: JSON.stringify({[requestField]: value})
          });
          const result = await response.json();
          if (!response.ok) throw new Error(result?.error || 'save failed');
          if (typeof result?.[resultField] !== 'boolean') throw new Error('Invalid control response');
          saved = result[resultField];
          // A valid server response is authoritative. Only a newer user intent
          // can require another write, never a malformed or differing response.
          if (desired === value) { desired = saved; paint(saved); }
        } catch (error) {
          // A failed/timed-out write may have committed: do not automatically
          // repeat it or send a compensating write. A fresh read can reconcile.
          desired = saved; paint(saved);
          if (feedback) {
            feedback.className = field + '-feedback error';
            feedback.textContent = error.message || 'Save failed';
          }
          break;
        }
      }
    } finally {
      saving = false;
      pendingSwitches--; switchRevision++;
    }
  };
  button.addEventListener('click', () => {
    if (button.disabled) return;
    desired = !desired; paint(desired); flush();
  });
}

function bindControls() {
  document.querySelectorAll('.weight-form').forEach(form => bindPolicySelect(form, 'weight'));
  document.querySelectorAll('.enabled-form').forEach(form => bindPolicySelect(form, 'enabled'));
  document.querySelectorAll('.switch').forEach(button => bindToggle(button));
  document.querySelectorAll('.bulk-action').forEach(button => button.addEventListener('click', async () => {
    const count = Number(button.dataset.count), source = button.dataset.source, action = button.dataset.action;
    if (!window.confirm(action === 'queued/cancel' ? 'Cancel ' + count + ' queued jobs for ' + source + '?' :
      'Retry ' + count + ' failed jobs for ' + source + '?')) return;
    const feedback = button.parentElement.querySelector('.bulk-feedback');
    button.parentElement.querySelectorAll('button').forEach(item => { item.disabled = true; });
    try {
      const response = await fetch('/v1/sources/' + encodeURIComponent(source) + '/' + action, {
        method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({confirm: true})
      });
      const result = await response.json();
      if (!response.ok) throw new Error(result.error || 'operation failed');
      feedback.textContent = String(result.cancelled ?? result.retried) + ' changed';
    } catch (error) {
      feedback.className = 'bulk-feedback error'; feedback.textContent = error.message || 'Operation failed';
    }
  }));
}

let historyObserver = null;
function rearmHistory() {
  const sentinel = byId('history-sentinel');
  if (document.hidden || !historyObserver || !sentinel?.dataset.cursor) return;
  // An intersection delivered during another read was intentionally skipped.
  // Re-check it when the shared slot is free, without accumulating requests.
  historyObserver.unobserve?.(sentinel);
  historyObserver.observe(sentinel);
}

function observeHistory() {
  const sentinel = byId('history-sentinel'), body = byId('history-body');
  if (!('IntersectionObserver' in window)) return;
  historyObserver = new IntersectionObserver(async entries => {
    if (document.hidden || inFlight || !entries[0].isIntersecting || !sentinel.dataset.cursor) return;
    inFlight = true;
    historyPaged = true;
    let succeeded = false;
    const ids = new Set([...body.children].map(tr => tr.dataset.historyId));
    try {
      const response = await fetch('/v1/history?limit=30&cursor=' + encodeURIComponent(sentinel.dataset.cursor), readOptions());
      const page = await response.json();
      if (!response.ok) throw new Error(page.error || 'history read failed');
      (page.items || []).forEach(item => {
        if (ids.has(item.id)) return;
        ids.add(item.id);
        const tr = historyRow(item); body.append(tr);
        byId('history-table')._tableSort.addRow(tr);
      });
      sentinel.dataset.cursor = page.next_cursor || '';
      setNotice('history-error', '');
      succeeded = true;
    } catch (error) {
      setNotice('history-error', error.message || 'History unavailable');
    } finally {
      inFlight = false;
      // A failed intersecting page must not become a tight network retry loop.
      // A subsequent scroll or the next dashboard refresh can retry it.
      if (succeeded) rearmHistory();
    }
  });
  historyObserver.observe(sentinel);
}

async function loadDashboard() {
  if (document.hidden || inFlight || pendingSwitches) return;
  const revision = switchRevision;
  inFlight = true;
  try {
    const response = await fetch('/v1/dashboard', readOptions());
    const data = await response.json();
    if (revision !== switchRevision || pendingSwitches) return;
    if (!response.ok && data.observation?.state !== 'unavailable') throw new Error('dashboard read failed');
    const view = captureView();
    if (renderDashboard(data)) {
      restoreView(view);
      if (!renderedOnce) { renderedOnce = true; observeHistory(); }
    }
  } catch (error) {
    if (revision !== switchRevision || pendingSwitches) return;
    setNotice('dashboard-error', 'Dashboard data unavailable: ' + (error.message || 'request failed') + '.');
    setLive(false);
  } finally {
    inFlight = false;
    rearmHistory();
  }
}

const REFRESH_INTERVAL_MS = 30000;
let inFlight = false;
let renderedOnce = false;
let historyPaged = false;
let refreshTimer = null;

// Background refresh: fetch /v1/dashboard on a timer and patch the DOM only.
// The page is never reloaded while data is renderable; window.location.reload()
// stays reserved for the one unrecoverable case (an unavailable shell that the
// observer has recovered from between the HTML and JSON responses).
function renderTick() { return loadDashboard(); }

function startRefreshTimer() {
  if (refreshTimer != null) clearInterval(refreshTimer);
  refreshTimer = setInterval(renderTick, REFRESH_INTERVAL_MS);
}

function pauseRefreshTimer() {
  if (refreshTimer == null) return;
  clearInterval(refreshTimer);
  refreshTimer = null;
}

function syncRefreshTimer() {
  if (document.hidden) pauseRefreshTimer(); else startRefreshTimer();
}

// A hidden tab must not poll the broker; return to the foreground refreshes
// once immediately (the interval only starts counting from now).
document.addEventListener('visibilitychange', () => {
  syncRefreshTimer();
  if (!document.hidden) renderTick();
});

const dashboardReady = loadDashboard();
// Keep the DOM patched in the background; a hidden tab does not poll.
syncRefreshTimer();

byId('queue-pause')?.addEventListener('click', async () => {
  const button = byId('queue-pause');
  button.disabled = true;
  try {
    const response = await fetch('/v1/queue/pause', {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({paused: button.dataset.paused !== 'true'})});
    if (!response.ok) throw new Error('Queue control failed');
    await loadDashboard();
  } catch (error) { byId('queue-pause-status').textContent = error.message; }
  finally { button.disabled = false; }
});
