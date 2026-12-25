-- Предметна область C19 «Зарядні станції електромобілів»: спільна схема частин Web і DPC.
-- Інваріанти: 1) на посту одна активна сесія (connector.status, змінює Web);
--             2) сума виділеної потужності не перевищує ліміту станції (station_power, змінює DPC).
-- Потужність - цілі кіловати; енергія - numeric(10,3) кВт·год; гроші - цілі копійки + валюта;
-- моменти часу - timestamptz; назва часової зони станції зберігається окремо (station.tz).

CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE app_user (
  id            text PRIMARY KEY,
  login         text NOT NULL UNIQUE,
  name          text NOT NULL,
  password_hash text NOT NULL,
  role          text NOT NULL CHECK (role IN ('user', 'staff'))
);

-- Довідник станцій (каталог Web).
CREATE TABLE station (
  id                  text PRIMARY KEY,
  address             text NOT NULL,
  tz                  text NOT NULL DEFAULT 'Europe/Kyiv',
  price_minor_per_kwh integer NOT NULL DEFAULT 950 CHECK (price_minor_per_kwh >= 0),
  currency            char(3) NOT NULL DEFAULT 'UAH'
);

-- Спільний ресурс: allocated_kw = сума kw прийнятих і ще не звільнених стартів сесій <= limit_kw.
-- CHECK (allocated_kw <= limit_kw) навмисно немає: режим без синхронізації на тестовій станції
-- має показати порушення інваріанта, а не помилку обмеження бази.
CREATE TABLE station_power (
  station_id   text PRIMARY KEY REFERENCES station (id),
  limit_kw     integer NOT NULL CHECK (limit_kw > 0),
  allocated_kw integer NOT NULL DEFAULT 0
);

CREATE TABLE connector (
  id         text PRIMARY KEY,
  station_id text NOT NULL REFERENCES station (id),
  max_kw     integer NOT NULL CHECK (max_kw > 0),
  status     text NOT NULL DEFAULT 'available' CHECK (status IN ('available', 'occupied', 'service'))
);
CREATE INDEX connector_free ON connector (station_id, id) WHERE status = 'available';

CREATE TABLE charge_session (
  id             text PRIMARY KEY,
  user_id        text NOT NULL REFERENCES app_user (id),
  connector_id   text NOT NULL REFERENCES connector (id),
  kw             integer NOT NULL CHECK (kw > 0),
  target_percent integer CHECK (target_percent BETWEEN 1 AND 100),
  energy_kwh     numeric(10, 3) NOT NULL DEFAULT 0 CHECK (energy_kwh >= 0),
  cost_minor     bigint CHECK (cost_minor >= 0),
  currency       char(3) NOT NULL,
  status         text NOT NULL CHECK (status IN ('held', 'charging', 'finished', 'expired', 'cancelled')),
  version        bigint NOT NULL DEFAULT 1 CHECK (version >= 1),
  created_at     timestamptz NOT NULL DEFAULT now(),
  expires_at     timestamptz NOT NULL,
  started_at     timestamptz,
  finished_at    timestamptz,
  CHECK (expires_at > created_at),
  CHECK (status <> 'charging' OR started_at IS NOT NULL),
  CHECK (status <> 'finished' OR (started_at IS NOT NULL AND finished_at IS NOT NULL AND cost_minor IS NOT NULL))
);
-- список «мої сесії» від найновіших: порядок за парою (created_at, id)
CREATE INDEX charge_session_owner_page ON charge_session (user_id, created_at DESC, id DESC);

-- Ключі ідемпотентності Web: запис робиться в одній транзакції з предметною зміною.
CREATE TABLE idempotency_key (
  user_id          text NOT NULL REFERENCES app_user (id),
  operation        text NOT NULL,
  key              text NOT NULL,
  fingerprint      text NOT NULL,
  state            text NOT NULL CHECK (state IN ('succeeded', 'rejected')),
  response_status  integer NOT NULL,
  response_headers jsonb NOT NULL DEFAULT '{}',
  response_body    jsonb,
  created_at       timestamptz NOT NULL DEFAULT now(),
  expires_at       timestamptz NOT NULL,
  PRIMARY KEY (user_id, operation, key)
);
CREATE INDEX idempotency_key_expires ON idempotency_key (expires_at);
