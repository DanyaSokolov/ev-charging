-- DPC ЛР1, ЛР3: прийняті запити старту сесії та таблиця ефектів спільного ресурсу station_power.

-- Прийнятий запит POST /v1/session-starts; id запиту = session_id (ключ ефекту картки).
CREATE TABLE session_start_request (
  id          text PRIMARY KEY,
  station_id  text NOT NULL REFERENCES station_power (station_id),
  kw          integer NOT NULL CHECK (kw > 0),
  state       text NOT NULL CHECK (state IN ('queued', 'processing', 'done', 'rejected', 'failed')),
  reason      text,
  execution   text,
  arrived_at  timestamptz NOT NULL DEFAULT now(),
  finished_at timestamptz,
  queue_ms    double precision,
  process_ms  double precision,
  deliver_ms  double precision
);
CREATE INDEX session_start_request_state ON session_start_request (state);

-- Таблиця ефектів: один рядок на ключ session_id. Рішення зберігається разом зі зміною ресурсу
-- в одній транзакції; повторна доставка повертає збережене рішення. released_at - потужність
-- повернуто станції після завершення сесії (рівно один раз).
CREATE TABLE session_effect (
  session_id  text PRIMARY KEY,
  station_id  text NOT NULL REFERENCES station_power (station_id),
  kw          integer NOT NULL CHECK (kw > 0),
  decision    text CHECK (decision IN ('accepted', 'rejected')),
  reason      text,
  deliveries  integer NOT NULL DEFAULT 1,
  applied_at  timestamptz NOT NULL DEFAULT now(),
  released_at timestamptz
);
CREATE INDEX session_effect_station ON session_effect (station_id) WHERE decision = 'accepted' AND released_at IS NULL;

-- Ключ ідемпотентності HTTP-запиту старту -> відбиток тіла й ідентифікатор прийнятого запиту.
CREATE TABLE session_start_key (
  key        text PRIMARY KEY,
  body_hash  text NOT NULL,
  request_id text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);
