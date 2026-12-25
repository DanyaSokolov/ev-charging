-- Web ЛР4: довгі операції, таблиця вихідних подій, оброблені повідомлення, сповіщення.
CREATE TABLE operation (
  id         text PRIMARY KEY,
  user_id    text NOT NULL REFERENCES app_user (id),
  kind       text NOT NULL CHECK (kind IN ('charging.start')),
  session_id text NOT NULL REFERENCES charge_session (id),
  status     text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'running', 'succeeded', 'failed')),
  version    bigint NOT NULL DEFAULT 1,
  attempts   integer NOT NULL DEFAULT 0,
  result     jsonb,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now()
);
-- на одну сесію не більше однієї незавершеної команди запуску
CREATE UNIQUE INDEX operation_one_active_per_session ON operation (session_id) WHERE status IN ('pending', 'running');

CREATE TABLE outbox (
  seq            bigserial PRIMARY KEY,
  id             uuid NOT NULL UNIQUE,
  topic          text NOT NULL,
  msg_key        text NOT NULL,
  type           text NOT NULL,
  entity_id      text NOT NULL,
  entity_version bigint NOT NULL,
  payload        jsonb NOT NULL,
  headers        jsonb NOT NULL DEFAULT '{}',
  created_at     timestamptz NOT NULL DEFAULT now(),
  published_at   timestamptz
);
CREATE INDEX outbox_unpublished ON outbox (seq) WHERE published_at IS NULL;

-- пара «обробник, подія»: позначка дедуплікації фіксується разом з ефектом
CREATE TABLE processed_message (
  handler      text NOT NULL,
  event_id     uuid NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (handler, event_id)
);

-- позиції сповіщень зростають у межах користувача; лічильник блокується до фіксації транзакції,
-- тому запис із меншою позицією не може зафіксуватися пізніше за запис із більшою (О5.3)
CREATE TABLE notification_head (
  user_id       text PRIMARY KEY REFERENCES app_user (id),
  last_position bigint NOT NULL DEFAULT 0
);
CREATE TABLE notification (
  user_id    text NOT NULL REFERENCES app_user (id),
  position   bigint NOT NULL CHECK (position > 0),
  id         uuid NOT NULL UNIQUE,
  dedup_key  text NOT NULL,
  kind       text NOT NULL,
  payload    jsonb NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (user_id, position),
  UNIQUE (user_id, dedup_key)
);
