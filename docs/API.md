# HTTP API брокера

Брокер принимает задания в надёжную очередь и отдаёт результат позже. Это не
прямой доступ к моделям. Точные проверки полей — в
[`compat.py`](../broker/compat.py), [`openclaw.py`](../broker/openclaw.py) и
[`voice.py`](../broker/voice.py).

## Поставить задание: `POST /v1/jobs`

```sh
curl --fail-with-body -H 'Content-Type: application/json' \
  -d '{"profile":"openclaw-unc-rvn-iq2xxs","kind":"chat","source":"example","payload":{"messages":[{"role":"user","content":"Привет"}]}}' \
  http://127.0.0.1:8088/v1/jobs
curl --fail-with-body http://127.0.0.1:8088/v1/jobs/JOB_ID
```

| Поле | Смысл |
| --- | --- |
| `profile` | Обязательно. Имя из таблицы ниже, иначе 400 `unknown profile` |
| `kind` | Обязательно: `chat`, `generate` или `transcribe` |
| `payload` | Тело запроса к модели, объект |
| `source` | Кто просит; от него зависят вес и очередь. По умолчанию равен `profile` |
| `external_id`, `source_item_id` | Идентификаторы клиента, до 256 символов. Без секретов и текста пользователя |
| `model`, `options` | Другая модель или её настройки для этого задания |
| `weight` | Вес, с которым запишется новый `source` (по умолчанию 5). Вес известного `source` не меняет |
| `producer_storage` | Хранение результата у клиента, см. [PRODUCER_STORAGE.md](PRODUCER_STORAGE.md) |

Ответ — 202 и задание с `id`. Состояния: `queued → running → completed | failed`;
при отмене — `cancel_requested` и `cancelled`. Повтор (`retry`) сохраняет `id` и
добавляет новую попытку.

### Профили

| Профиль | `source` | `kind` | Требования |
| --- | --- | --- | --- |
| `openclaw-*` | любой | `chat` | Сообщения в формате Ollama, см. [OPENCLAW_ROUTE.md](OPENCLAW_ROUTE.md). Без `producer_storage` |
| `nextcloud-eval-qwen-64k-v1` | `nextcloud`, `nextcloud-alt10` | `generate` | Оба идентификатора, 1–4 изображения, `think: true`, см. [NEXTCLOUD.md](NEXTCLOUD.md) |
| `olya-vision-qwen4` | `olya-vision` | `generate` | `prompt`, 1–16 изображений, `format` — JSON Schema |
| `olya-decision-qwen4` | `olya-decision` | `generate` | `prompt` и `format`, без изображений |
| `syncopia-memory-qwen4` | `syncopia-telegram-memory` | `chat` | Сообщения `system` и `user`; либо `format`, либо `think: "low"` |
| `shutterstock-video` | `shutterstock-video` | `generate` | `prompt`, до 12 кадров, `format` — JSON Schema |
| `voice-*` | `local-voice` | `transcribe` | Звук в base64, см. [VOICE.md](VOICE.md) |

Если профиль убрали из кода, его старые задания по-прежнему видны во всех
ответах, но новое поставить нельзя (400), а повторить старое нельзя (409).
Оставшееся в очереди задание такого профиля завершится ошибкой.

### Повторная отправка

Для `olya-vision`, `olya-decision`, `syncopia-telegram-memory`, `openclaw`,
`nextcloud`, `local-voice` и для любых заданий с `producer_storage` повтор с тем
же `external_id` возвращает прежнее задание. Если под тем же ключом пришёл другой
запрос, `openclaw`, `nextcloud` и `local-voice` отвечают 400. У остальных `source`
одинаковый `external_id` может быть у нескольких заданий.

### Модель и её пределы

`model` и `options` из задания сильнее значений профиля и `payload`.
`num_ctx` и `num_predict` — целые больше нуля. Предел для обоих — наибольший
контекст среди профилей с этой моделью; для модели без профиля брокер спрашивает
Ollama (`/api/show`). Больше предела или предел неизвестен — 400, молча ничего не
урезается. Это предел модели, а не обещание, что хватит памяти. Для `transcribe`
эти поля запрещены.

### Новый `source`

Неизвестный `source` сам записывается в файл политики: включён, приём разрешён.
Уже известные записи и режим обслуживания при этом не меняются.

## Все адреса

«Токен» — `Authorization: Bearer …` из `BROKER_STORAGE_TOKEN_FILE`.
«Если своё» — токен нужен только для заданий с `producer_storage`.
Остальное без проверки доступа, поэтому порт нельзя открывать наружу.

| Метод | Путь | Что делает | Токен |
| --- | --- | --- | --- |
| POST | `/v1/jobs` | Поставить задание | если своё |
| GET | `/v1/jobs/{id}` | Состояние и результат | если своё |
| GET | `/v1/jobs/{id}/status` | Краткое состояние без содержимого | да |
| GET | `/v1/jobs/{id}/attempts` | Попытки | если своё |
| POST | `/v1/jobs/{id}/cancel`, `/retry` | Отменить, повторить | если своё |
| POST | `/v1/jobs/{id}/input-received`, `/ack` | Подтвердить сохранение входа и результата | да |
| GET | `/v1/jobs/{id}/receipt` | Квитанция | да |
| POST | `/v1/jobs/{id}/nextcloud-priority` | Поднять новую загрузку | если своё |
| GET | `/v1/correlations` | Найти задания по `source`, `external_id`, `source_item_id` | нет |
| POST | `/openclaw/api/chat` | Чат с ожиданием ответа | нет |
| POST | `/v1/olya-vision/generate`, `/v1/olya-decision/generate`, `/v1/syncopia-memory/extract`, `/v1/shutterstock-video/generate` | То же, что профиль, но с ожиданием ответа. Поле `model` обязательно (кроме видео) и должно совпадать с моделью профиля | нет |
| POST | `/api/chat`, `/api/generate` | Приём в форме Ollama с полем `profile`, 202. Ответа модели не ждёт | нет |
| POST | `/v1/queue/pause` | `{"paused": true\|false}` | нет |
| GET | `/v1/sources` | Текущая политика | нет |
| POST | `/v1/sources/{name}/weight` | `{"weight": 1..10}` | нет |
| POST | `/v1/sources/{name}/dispatch`, `/enabled` | `{"paused": …}`, `{"enabled": …}` | нет |
| POST | `/v1/sources/{name}/admission` | `{"allowed": …}` | нет |
| POST | `/v1/sources/{name}/queued/cancel`, `/failed/retry` | Для всех заданий `source`, `{"confirm": true}` | если своё |
| POST | `/v1/maintenance/admission` | Закрыть приём для всех, см. [OPERATIONS.md](OPERATIONS.md) | да |
| POST | `/v1/maintenance/compact` | Очистить подтверждённые результаты | да |
| GET | `/dashboard`, `/v1/dashboard` | Панель и её данные | нет |
| GET | `/v1/forecast` | Ближайшие запуски, `limit` до 20 | нет |
| GET | `/v1/history` | Завершённые задания, `limit`, `cursor` | нет |
| GET | `/v1/analytics` | Показатели за окна, `window=300,1800` секунд | нет |
| GET | `/v1/audit-events` | События: `source`, `job_id`, `since`, `limit` до 1000 | нет |
| GET | `/v1/metrics`, `/v1/storage/health`, `/healthz` | Состояние брокера | нет |
| GET | `/v1/voice/capabilities`, `/v1/nextcloud/capabilities` | Что поддержано | нет |
| GET | `/v1/nextcloud/priority` | Всегда `enabled: false`, оставлено для старых клиентов | нет |

Без токена панель, прогноз, история, события и поиск просто не показывают задания
с `producer_storage`.

## Ошибки

`error` бывает строкой или объектом:

```json
{"error":"текст"}
{"error":{"code":"source_admission_blocked","message":"текст"},"source":"…","admission_allowed":false}
```

| Код | Когда | Что делать |
| --- | --- | --- |
| 400 | Неверный запрос, неизвестный профиль или модель, чужой ключ повтора | Исправить запрос |
| 401 | Нет токена или он неверный | Исправить токен |
| 403 | Приём закрыт для `source` или для всех | Подождать |
| 404 | Нет такого адреса или задания | Проверить адрес |
| 408, 411, 413 | Только OpenClaw: тело идёт дольше 10 с, нет `Content-Length`, слишком большое | Повторить с тем же ключом или уменьшить |
| 409 | Повтор в неподходящем состоянии, спорная квитанция, задание OpenClaw отменено | Прочитать состояние задания |
| 410 | Результат OpenClaw уже удалён по сроку | Отправить новый запрос |
| 429 | У `nextcloud` больше 256 МиБ невыполненных входных данных | Повторить позже с тем же ключом |
| 502 | Задание завершилось ошибкой | Прочитать `/v1/jobs/{id}` |
| 503 | Не настроен токен, данные панели недоступны | Проверить настройки |
| 504 | Не дождались; задание могло продолжиться | Сначала проверить задание |

Число заданий в очереди не ограничено.
