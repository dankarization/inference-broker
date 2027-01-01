# Inference broker queue

[English](#english) · [Русский](#russian)

<a id="english"></a>
## English

One queue for everything that needs the local GPU. Programs send jobs over HTTP;
the broker keeps them in SQLite, decides who goes next, wakes the GPU machine and
runs one language model job at a time and voice jobs on their own workers.

```mermaid
flowchart LR
    P["Programs"] --> A["HTTP"]
    A --> Q[("SQLite: jobs, attempts, events")]
    Q --> S["Scheduler"]
    S -->|one at a time| O["Ollama"]
    S --> T["Strata"]
    S --> V["Voice workers"]
    Q --> D["Dashboard and forecast"]
```

The queue lives on a machine that is always on. The GPU machine may sleep: it is
woken only when there is a job to run. Python 3.11+, standard library only.

- [HTTP API](docs/API.md) (Russian)
- [OpenClaw](docs/OPENCLAW_ROUTE.md) (Russian)
- [Nextcloud](docs/NEXTCLOUD.md)
- [Voice](docs/VOICE.md) and the [GPU workers](workers/README.md)
- [Storage and retention](docs/PRODUCER_STORAGE.md)
- [Running the queue](docs/OPERATIONS.md): order of jobs, pauses, dashboard,
  reports, recovery

![Dashboard](docs/images/dashboard-1440.png)

### Local start

```sh
cp config/local.example.json config/local.json
chmod 600 config/local.json
# Put the Ollama URL and the MAC address of the GPU machine into local.json.
BROKER_LOCAL_CONFIG=./config/local.json BROKER_DISPATCH_ENABLED=false BROKER_DB=./broker.sqlite3 python3 -m broker
```

Check it with `curl --fail http://127.0.0.1:8088/healthz`. This accepts jobs and
runs none. `BROKER_DISPATCH_ENABLED=true` turns running on; then name the allowed
sources in `BROKER_DISPATCH_SOURCES` or in a policy file, `BROKER_SOURCES_POLICY`:

```json
{"version":1,"sources":{"openclaw":{"enabled":true,"admission_allowed":true,"weight":2},"nextcloud":{"enabled":true,"admission_allowed":true,"weight":7}}}
```

A smaller weight means more GPU time. Keep the port on a trusted interface: most of
the API has no login.

### Install and update

Releases live in `~/.local/share/ollama-inference-broker/releases/<commit>`, and
`current` points at the running one. Settings stay in
`~/.config/ollama-inference-broker/`. Prepare the host once:

```sh
mkdir -p "$HOME/.config/ollama-inference-broker" "$HOME/.config/systemd/user" "$HOME/.local/share/ollama-inference-broker/releases"
# local.json: Ollama URL and MAC, see config/local.example.json. broker.env: everything else.
install -m 600 config/local.example.json "$HOME/.config/ollama-inference-broker/local.json"
install -m 600 /dev/null "$HOME/.config/ollama-inference-broker/broker.env"
```

Then, from a clean checkout, `scripts/deploy.sh SSH_HOST` ships the committed HEAD,
switches `current`, restarts the unit and checks `/healthz`. If the new release does
not become healthy, the previous one is started again. Three releases are kept.

`systemctl --user reload ollama-inference-broker.service` lets the running job finish
before anything new starts. Do not use `systemctl --user kill -s SIGUSR1`: it can
also hit the running request.

### Strata

`BROKER_STRATA_URL` and `BROKER_STRATA_TOKEN_FILE` connect a
[Strata](https://github.com/Niko1221/Strata) server. It fills the whole GPU, so the
broker unloads Ollama before a Strata job and Strata before any other GPU job.
`BROKER_STRATA_NEXTCLOUD=true` moves the Nextcloud lane there, including jobs
already queued.

### Tests

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s tests
node tests/dashboard_dom.cjs
# Needs Chromium and Python websockets:
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=. python3 tests/browser_dashboard.py
```

The tests need Linux and use no real models.

---

<a id="russian"></a>
## Русский

Одна очередь для всего, чему нужна локальная видеокарта. Программы присылают
задания по HTTP, брокер хранит их в SQLite, решает, чья очередь, будит машину с
видеокартой и выполняет задания по одному: на Ollama, на Strata или в голосовых
обработчиках.

Если задан файл политики, каждый `source` получает долю времени, обратную своему
весу: чем меньше вес, тем больше времени. Число моделей на долю не влияет. Внутри
`source` задания одной модели идут подряд, чтобы реже её менять. Запущенное задание
не прерывается. Без политики задания идут в порядке поступления.

Паузу очереди и отдельных `source` можно включить на панели `/dashboard`. Во время
паузы задания принимаются, но не запускаются; после перезапуска пауза остаётся.

Запуск, установка и тесты описаны выше, остальное — в документах:
[API](docs/API.md), [OpenClaw](docs/OPENCLAW_ROUTE.md),
[Nextcloud](docs/NEXTCLOUD.md), [голос](docs/VOICE.md),
[хранение](docs/PRODUCER_STORAGE.md), [работа с очередью](docs/OPERATIONS.md).

Порт брокера нельзя открывать наружу. Адреса, MAC и токены хранятся только в
настройках на самой машине, не в Git.
