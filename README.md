# Зарядні станції електромобілів — спільний проєкт двох курсів

## 1. Курс і тема

- Курси: «Обмін даними у Web-застосунках» (далі Web) і «Технології розподілених систем та
  паралельних обчислень» (далі DPC), ХНУРЕ, кафедра Інформатики.
- Тема: **C19 «Зарядні станції електромобілів»** — одна тема на обидва курси, один репозиторій.
- Команда: Соколов Д. Р., Бугайов О., група ІТІНФ-23-1. Викладач: Ковтуненко А. Р.

## 2. Проєкт

Мережа зарядних станцій. Станція має ліміт потужності й кілька постів. Водій займає пост,
запускає заряджання, зупиняє його й отримує енергію та вартість.

- **Ролі.** `user` — водій, бачить лише свої сесії; `staff` — оператор: обслуговування постів, тариф.
- **Головна операція Web.** `POST /v1/sessions` — зайняти пост і створити сесію в одній транзакції.
- **Стани сесії.** `held → charging → finished`; `held → cancelled | expired`. Інших переходів
  немає (`backend/app/domain/session_rules.py`).
- **Інваріанти.** 1) на посту одна активна сесія (Web); 2) сума виділеної потужності не
  перевищує ліміт станції (DPC).
- **Величини.** Потужність — цілі кВт; енергія — `Decimal`, три знаки; гроші — цілі копійки;
  час — RFC 3339, інтервали `[початок, кінець)`.
- **Зовнішня система.** Імітатор «контролер станції» з комплекту курсу: 2–5 с, 10 % відмов.
- **Зміна ЛР6 (Web).** Тариф за годинами доби замість єдиної ціни.
- **Розрахунок DPC.** Енергія сесії — інтеграл `P(t) = Pmax / (1 + t/τ)`.

## 3. Архітектура

```
 браузер, CLI ──► nginx ──► app-a, app-b ──┐                ┌── ray-head, ray-worker
                    │                      ▼                │
              gateway-a, -b            PostgreSQL ◄──── api (DPC) ──► spark-runner ──► Spark
                    ▲                   ▲      ▲            ▲  ▲
        notifications│     outbox       │      │            │  └── coordinator-a, -b ◄─► etcd
                   Kafka ◄── publisher ─┘      │            │
                    │  domain-events           │            │ POST /v1/session-starts
                    └──────────► worker ───────┴────────────┘──► external-sim
                    │  charger-telemetry
                    └──────────► stream (Spark Structured Streaming) ──► PostgreSQL
```

Усі процеси Python — один образ (`backend/`), команда запуску обирає процес. Код поділено на шари:

| Шар | Каталог | Що робить |
|---|---|---|
| API | `backend/app/api` | маршрути: розбір запиту згенерованими DTO, один виклик сервісу |
| Сервіси | `backend/app/services` | сценарії, транзакції, рішення; SQL не містять |
| Репозиторії | `backend/app/repositories` | лише SQL, отримують готове з'єднання |
| Домен | `backend/app/domain` | чисті правила без вводу-виводу |
| Клієнти | `backend/app/clients` | вихідні HTTP-виклики (DPC, контролер станції) |
| Процеси | `backend/app/workers` | публікатор, обробник подій, задача Ray, координатор |
| Ядро | `backend/app/core` | налаштування, пул БД, журнал, Problem Details, керовані відмови |

Контракт один — `openapi.yaml`. З нього `sh tools/gen_models.sh` генерує
`backend/app/models/generated.py`; ці DTO використовують маршрути обох частин і клієнт Web → DPC.

### Спільний проєкт

- **Хто що змінює.** Web змінює сесії та пости. Потужність станції (`station_power`) змінює
  лише DPC — приймач ефектів `services/power.py`. Web потужність не резервує.
- **Спільні ідентифікатори.** `session_id` (він же ключ ефекту й ідентифікатор запиту DPC),
  `station_id`, пост.
- **Взаємодія.** Обробник подій Web надсилає `POST /v1/session-starts`
  `{session_id, station_id, kw}` зі службовим токеном і читає рішення з
  `GET /v1/session-starts/{id}`: `done`, `rejected` (`limit-exceeded`) або `failed`.
- **Повтори й недоступність.** Повтор команди з тим самим `session_id` повертає вже ухвалене
  рішення. На 429, 503 і тайм-аут обробник повторює виклик із паузою; зміщення Kafka фіксується
  лише після локальної транзакції.
- **Повернення потужності.** Зупинка сесії або відмова запуску викликає
  `power.release(conn, session_id)` у транзакції Web — рівно один раз.
- **Навантаження наживо.** `GET /v1/stations` показує `load_kw` — останнє остаточне вікно
  потокової панелі DPC.
- **Наскрізний приклад.** `POST /v1/sessions` → 201 `held` → `POST /v1/sessions/{id}/starts` →
  202 → подія `charging.requested` → обробник → DPC `done` → контролер станції → сесія
  `charging`, сповіщення у WebSocket. Відмова на будь-якому кроці: сесія `cancelled`, пост і
  потужність вільні.

## 4. Структура репозиторію

| Шлях | Призначення |
|---|---|
| `backend/` | код сервера обох частин, тести (`tests/`), `Dockerfile` |
| `openapi.yaml`, `checks.yaml` | контракт і налаштування перевірки (розділи `web`, `dpc`, `scenario`) |
| `migrations/` | схема й початкові дані; `contract/` — крок звуження ЛР6, вручну |
| `compose.yaml`, `configs/` | стенд із профілями, nginx, теми Kafka, Spark |
| `spark/` | образ Spark, задачі `jobs/report.py` і `jobs/stream.py` |
| `client/` | вебклієнт, `cli.mjs` (Web), `platform_cli.py` (DPC) |
| `tools/` | засоби комплектів: навантаження, генератори, імітатор, поступове оновлення |
| `experiments/web`, `experiments/dpc`, `experiments/joint` | сценарії перевірок і дослідів |
| `results/` | виведення реальних запусків |

## 5. Збирання й запуск

Потрібні Docker із Compose, `uv` (Python 3.14), Node.js для клієнта. Усі команди — з кореня.

```sh
cp .env.example .env                              # порти; змініть, якщо зайняті
docker compose --profile web up -d --build        # Web + api DPC (спільний сценарій)
docker compose --profile dpc up -d --build        # DPC ЛР1–2: лише api
EXECUTION=ray docker compose --profile ray up -d  # + кластер Ray (ЛР3); api виконує запуски через Ray
docker compose --profile spark up -d              # + Spark і spark-runner (ЛР4)
docker compose --profile stream up -d             # + Kafka і потокова задача (ЛР5)
docker compose --profile coord up -d              # + etcd і два координатори (ЛР6)
docker compose --profile all down                 # зупинити; томи лишаються
```

Міграції застосовує сервіс `migrate` під час запуску. Профілі вмикають по одному: повний стенд
потребує близько 10 ГБ пам'яті. Каталог проєкту має бути доступний Docker для монтування
(colima монтує лише домашній каталог; із `/tmp` чи `/private` сервіс `migrate` не знайде файлів).

Користувачі: `driver1` / `driver1-pass`, `driver2` / `driver2-pass`, `operator` / `operator-pass`
(staff). Службовий токен DPC — `API_TOKEN` (`dev-token`).

```sh
python3 -m http.server 8081 --directory client    # вебклієнт: http://localhost:8081
node client/cli.mjs main                          # консольний клієнт Web
uv run --no-project --python 3.14 python client/platform_cli.py start st-highway 22  # клієнт DPC
```

`platform_cli.py` потребує Python 3.10 або новішого, тому запускається через `uv`. Якщо
`NGINX_PORT` змінено, консольному клієнту Web потрібна адреса:
`EV_API=http://localhost:<порт> node client/cli.mjs main`; у браузері — рядок із `client/index.html`.

Образи двох версій для ЛР6 Web збираються з тегів git:

```sh
for t in v1 v2; do git archive $t backend | tar -x -C /tmp/ev-$t && docker build -t ev-charging-joint:$t /tmp/ev-$t/backend; done
```

(каталоги `/tmp/ev-v1`, `/tmp/ev-v2` створіть заздалегідь: `mkdir -p /tmp/ev-v1 /tmp/ev-v2`). Потрібен клон
git із тегами `v1` і `v2`; в архіві без `.git` тегів немає.

## 6. Лабораторні роботи

Позначка **Я** — ядро, **О** — основний пункт понад ядро, **Д** — додатковий.
Файли без каталогу — у `backend/app`. Результати Web — `results/web/<крок>.txt`, DPC — `results/dpc/`.

### Web ЛР1. Контракт, модель і перша операція — `lab1.txt`: пройдено 37 перевірок із 37

| Пункт | Де реалізовано | Свідчення |
|---|---|---|
| О1.1 Я | розділ 2, `domain/session_rules.py` | модульні тести `unit.txt` |
| О1.2 Я | `migrations/001_core.sql` | типи `timestamptz`, `numeric`, цілі копійки |
| О1.3 Я | `openapi.yaml` | `contract.txt`: опис чинний |
| О1.4 Я | `services/sessions.py: create` | 201 з `Location`; 400, 404, 409, 422 — Problem Details |
| О1.5 О | `repositories/sessions.py: page`, `domain/cursor.py` | 12 записів на 4 сторінках без пропусків і дублів |
| О1.6 О | `api/health.py`, `core/middleware.py` | `/health` на обох екземплярах, рядок журналу JSON |
| О1.7 Я | `client/` | `client.txt`, `ui.txt` |
| Д1.1, Д1.3, Д1.4, Д1.5 | `domain/`, `core/tracing.py`, `domain/pricing.py` | `unit.txt`, `lab1.txt` |
| Д1.2 | `client/cli.mjs` (JavaScript, сервер — Python) | `client.txt` |

### Web ЛР2. Конкуренція та повторення — `lab2.txt`: пройдено 44 із 44

| Пункт | Де реалізовано | Свідчення |
|---|---|---|
| О2.1 Я | `repositories/stations.py: take` — атомарний умовний `UPDATE` | 20 одночасних запитів на один пост: один 201, 19 × 409 |
| О2.2 Я | `services/idempotency.py` | повтор через інший екземпляр — та сама відповідь; інше тіло — 422 |
| О2.3 О | відмова `after_commit_before_response` | повтор із ключем повертає збережений результат |
| О2.4 О | `client/api.js` | `client.txt` |
| Д2.3 | другий інваріант — у DPC, `services/power.py` | 10 запусків по 30 кВт, ліміт 150: заряджаються не більше п'яти |
| Д2.4 | `repositories/sessions.py: set_target` | дві зміни з одним ETag: 200 і 412 |
| Д2.5 | `services/sessions.py: stop` | 10 одночасних зупинок: потужність 130 → 30 кВт один раз |

### Web ЛР3. Вхід і доступ — `lab3.txt`: пройдено 42 із 42

| Пункт | Де реалізовано | Свідчення |
|---|---|---|
| О3.1 Я | `services/auth.py` — непрозорий токен, у базі лише SHA-256 | вхід, вихід, строк дії |
| О3.2 Я | `api/deps.py`, власник у кожному запиті SQL | чужий і відсутній об'єкт — однаковий 404; без ролі — 403 |
| О3.3 О | `core/middleware.py` | CORS лише для `CLIENT_ORIGIN` |
| О3.4 О | `client/` | `client.txt`, `ui.txt` |

### Web ЛР4. Довгі операції, події й зовнішня система — `lab4.txt`: пройдено 34 із 34

| Пункт | Де реалізовано | Свідчення |
|---|---|---|
| О4.1 Я | `services/operations.py: start` | 202, `Location`, `Retry-After` |
| О4.2 Я | `services/outbox.py`, `workers/publisher.py` | подія в Kafka з тим самим id |
| О4.3 Я | `services/charging.py`, `clients/` | успіх, відмова контролера, відмова DPC через ліміт, 503 |
| О4.4 О | `publisher_before_send`, `after_external_before_commit` | один ефект і одне сповіщення після перезапуску |
| О4.5 О | `client/` | `client.txt` |
| Д4.1, Д4.3 | `domain/events.py`, `core/tracing.py` | CloudEvents 1.0; один `trace_id` у Web API, публікаторі, обробнику й DPC API |

### Web ЛР5. Сповіщення через WebSocket — `lab5.txt`: пройдено 29 із 29

| Пункт | Де реалізовано | Свідчення |
|---|---|---|
| О5.1 Я | `api/ws.py`, `services/notifications.py: issue_ticket` | одноразовий квиток, перевірка Origin, 1008 після виходу |
| О5.2 Я | `workers/notification_reader.py`, `services/realtime.py` | два клієнти на різних шлюзах отримують сповіщення |
| О5.3 О | `services/notifications.py: add, feed` | відновлення без пропусків і дублів |
| О5.4 О | `client/api.js: NotificationFeed` | `ui.txt` |

### Web ЛР6. Зміна системи та поступове оновлення — `lab6.txt`: пройдено 59 із 59

| Пункт | Де реалізовано | Свідчення |
|---|---|---|
| О6.1 Я | `migrations/008_tariff_expand.sql`, `tools/backfill_tariffs.sh`, прапорець `tod_tariff` | розширення, заповнення порціями, повернення до v1 без втрат |
| О6.2 О | `docs/client-v1.json`, `experiments/web/compat.py` | клієнт v1 проходить проти v1, v2 і після повернення |
| О6.3 Я | `core/serve.py`, `core/lifecycle.py` | `/ready` 503, розпочатий запит завершено, WebSocket 1012 |
| О6.4 О | `tools/rolling-update.sh`, `tools/workload`, `experiments/web/load_scenario.py` | 2664 запити під час оновлення v1 → v2, технічних помилок 0 (0 %); відповідали обидві версії |

### DPC ЛР1. Черга, пул, спільний ресурс — `results/dpc/lab1/`

| Пункт | Де реалізовано | Результат |
|---|---|---|
| О1.1 Я | `services/intake.py: accept` | 202, запит доходить до `done` |
| О1.2, О1.3 Я | `services/pipeline.py` | 216 прийнято, 3012 × 429 з `Retry-After`; у черзі до 50, в обробці до 4; `/health` p95 2,04 мс |
| О1.4 Я | `services/power.py` | без захисту: 3 з 3 запусків порушили ліміт (187–198 кВт за ліміту 150); із блокуванням — жодного |
| О1.5 О, Д1.2 | `services/timelog.py` | p50 528,8 мс, p95 762,1 мс; закон Літтла: 3,006 проти 2,948 |
| Д1.4 | `services/pipeline.py: install_sigterm` | 54 прийняті до SIGTERM оброблено, 55 × 503 під час зупинки |

### DPC ЛР2. Паралельний розрахунок — `results/dpc/lab2/`

| Пункт | Де реалізовано | Результат |
|---|---|---|
| О2.1 Я | `services/compute.py`, `domain/integrate.py` | похибка ≤ 2,1e-13 для 1, 2 і 4 процесів |
| О2.2 О | `domain/integrate.py` | відношення похибок 4,00 / 4,00 / ≈16 |
| О2.3 Я | `tools/bench_table.py` | T = 1,096 / 0,587 / 0,402 с; S = 1,87 / 2,72; E = 0,93 / 0,68 |
| О2.4 Я | `domain/integrate.py: part_shared` | без синхронізації 50,9–58,6 замість 82,396 |
| Д2.5, Д2.6 | `services/histogram.py`, `compute.py: cancel` | гістограма однакова; скасування за 0,05 с |

### DPC ЛР3. Ray і таблиця ефектів — `results/dpc/lab3/`

| Пункт | Де реалізовано | Результат |
|---|---|---|
| О3.1 Я | `services/ray_dispatch.py`, `workers/ray_tasks.py` | 13 `done`, 7 `rejected` через Ray |
| О3.2 О, Д3.4 | `RayDispatcher` | незавершених не більше 8; затримка приймача 300 мс: частка 429 0,261 → 0,515 |
| О3.3 Я | `repositories/power.py: insert_effect` | 8 одночасних дублів — один ефект |
| О3.4 Я | відмова `after_effect_before_ack` | один рядок ефекту, дві доставки, 50 кВт |
| Д3.3 | `services/intake.py` | повтор із ключем — та сама відповідь; інше тіло — 409 |

### DPC ЛР4. Пакетний звіт Spark — `results/dpc/lab4/`

| Пункт | Де реалізовано | Результат |
|---|---|---|
| О4.1 О | `tools/generator/` | 2 000 000 рядків, 60 станцій, частка «гарячої» 0,35 |
| О4.2, О4.3 Я, Д4.3 | `services/reports.py`, `spark/jobs/report.py` | 384 групи збігаються з еталоном точно |
| О4.4 О, Д4.2 | параметри звіту | медіани 8,37 / 8,40 / 8,87 / 7,48 с; плани `plan_*.txt` |
| О4.5 О | — | виконавця зупинено, звіт дорівнює еталону |

### DPC ЛР5. Потоковий розрахунок — `results/dpc/lab5/`

| Пункт | Де реалізовано | Результат |
|---|---|---|
| О5.1 О | `tools/generator/telemetry.json` | 30 дублів відкинуто; без дедуплікації 30 вікон відрізняються |
| О5.2, О5.5 Я | `spark/jobs/stream.py`, `services/panel.py` | 102 вікна, потік дорівнює пакетному розрахунку |
| О5.3 О | межа запізнення | 1 хв: втрачено 7 з 7 пізніх подій; 3 хв: втрачено 5 |
| О5.4 Я | відмова `stream_after_sink_before_commit` | після відновлення результат збігається |

### DPC ЛР6. Координація — `results/dpc/lab6/`

| Пункт | Де реалізовано | Результат |
|---|---|---|
| О6.1 Я | `workers/coordinator.py`, `core/etcd.py` | перехід ролі 3,46 / 3,72 / 5,10 с за TTL 5 с |
| О6.2 Я | `services/coordination.py`, `domain/fencing.py` | запис старого власника відхилено (`stale-generation`) |
| О6.3 О | `lab6.py pause`, `pause-nofence` | без перевірки покоління сума 240 кВт > 200 |

## 7. Досліди

| Що | Команда | Результат |
|---|---|---|
| Усі перевірки Web | `sh experiments/web/run_all.sh` | `results/web/*.txt` |
| Режим без захисту поста | `sh experiments/web/unsafe_mode.sh` | `unsafe.txt`: кілька активних сесій на посту в 5 колах із 5; захищений пост — один 201 |
| Усі перевірки DPC | `uv run --no-project --python 3.14 python experiments/dpc/check_all.py` | `results/dpc/check_all*.txt`: жодного FAIL |
| Дослід DPC | `uv run --no-project --python 3.14 python experiments/dpc/lab1.py queue-full` (так само `lab2.py` … `lab6.py`) | `results/dpc/labN/` |
| Спільний сценарій | `sh experiments/joint/run.sh 5` | `results/joint/`: 5 сценаріїв із 5, 60 запитів; після зупинок `allocated_kw` = 0 |
| Модульні тести | `cd backend && uv run pytest -q` | 64 пройдено, 5 пропущено (тести DPC з базою потребують `DATABASE_URL`) |

Вимірювання виконано на одному вузлі: colima, 4 vCPU, 5,8 ГБ. Повний стенд одночасно не
запускався, тому `check_all.py` виконано окремо для кожного профілю
(`--out check_all-<профіль>.txt`). Пункт, сервіс якого не готовий, позначається SKIP, тому перед
перевіркою: профіль `ray` запускають з `EXECUTION=ray` (О3.2); у профілі `spark` спершу
`uv run --no-project --python 3.14 python experiments/dpc/lab4.py data` — набори даних у том `data`
(О4.3); у профілі `stream` — `... experiments/dpc/lab5.py base` — події в Kafka (О5.5).

## 8. Межі гарантій і керовані відмови

Відмову вмикає файл-прапорець: `docker compose exec app-a touch /faults/<місце>`. Процес
завершується в цьому місці один раз, пише `fault.hit` у журнал і перезапускається.

| Місце | Що перевіряє |
|---|---|
| `after_commit_before_response` | повтор із ключем повертає збережену відповідь |
| `publisher_before_send` | подія лишається в `outbox` і публікується після перезапуску |
| `after_external_before_commit` | повторний виклик контролера з тим самим ключем не дає другого запуску |
| `after_effect_before_ack` | повтор задачі Ray отримує збережене рішення |
| `stream_after_sink_before_commit` | мікропакет записується вдруге без зміни результату |

- Доставка подій — «щонайменше один раз»; обробники відкидають дублі за id події.
- Відхилений запуск остаточний для сесії: водій починає нову.
- Черга DPC живе в пам'яті: після SIGKILL `api` прийняті запити не відновлюються; після SIGTERM
  оброблюються всі.
- Режими без захисту (`INVARIANT_MODE=unsafe`, `RESOURCE_MODE=unprotected`, `FENCING=off`) діють
  лише на тестові станції `st-unsafe`, `test-unprotected`, `test-nofence`.
- Перевірка покоління захищає ресурс, а не координатор: старий власник усе ще надсилає запис,
  ресурс його відхиляє.
- Досліди показують поведінку на одному вузлі; відмови мережі між вузлами не відтворювалися.

## 9. Внесок і бібліотеки

Проєкт виконує команда з двох студентів: Соколов Д. Р. і Бугайов О.

- **Комплекти курсів** (репозиторії викладача, ліцензія MIT, © Andrii Kovtunenko — файл
  [LICENSE.course-kit](LICENSE.course-kit)): основа `compose.yaml`, образи, службові засоби в
  `tools/`, імітатор контролера станції, `configs/`. Змінені файли адаптовано до теми.
- **Генеративні інструменти** (ШІ-асистент) використовувалися під час написання коду, сценаріїв
  дослідів і тексту. Усі числа в цьому файлі взято з файлів `results/`, отриманих запусками на
  описаному стенді.

| Бібліотека | Для чого | Де |
|---|---|---|
| FastAPI, uvicorn | HTTP і WebSocket | `backend/app/api`, `main_*.py` |
| psycopg 3 | PostgreSQL, транзакції | `core/db.py`, `repositories/` |
| aiokafka | Kafka | `core/kafka.py`, `workers/`, `repositories/telemetry_topic.py` |
| httpx | вихідні виклики | `clients/` |
| Ray | задачі ЛР3 | `workers/ray_tasks.py`, `services/ray_dispatch.py` |
| PySpark | звіт і потік | `spark/jobs/` |
| pyarrow | еталон звіту | `repositories/report_files.py` |
| datamodel-code-generator | DTO з OpenAPI | `tools/gen_models.sh` |
