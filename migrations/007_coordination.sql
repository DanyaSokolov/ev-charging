-- DPC ЛР6: роль "балансувальник потужності"; захищений запис - ліміт потужності поста.
-- Інваріант: сума лімітів постів станції <= limit_kw станції (station_power).
CREATE TABLE post_limit (
  station_id text NOT NULL REFERENCES station_power (station_id),
  post_id    text NOT NULL,
  limit_kw   integer NOT NULL CHECK (limit_kw >= 0),
  PRIMARY KEY (station_id, post_id)
);

-- Зареєстровані покоління власника ролі (покоління = create_revision ключа ролі в etcd).
CREATE TABLE role_generation (
  generation    bigint PRIMARY KEY,
  owner         text NOT NULL,
  registered_at timestamptz NOT NULL DEFAULT now()
);

-- Історія операцій ресурсу: і прийняті, і відхилені записи; seq задає порядок на ресурсі.
CREATE TABLE operation_history (
  seq               bigserial PRIMARY KEY,
  kind              text NOT NULL CHECK (kind IN ('register', 'write')),
  op_id             text,
  station_id        text,
  post_id           text,
  limit_kw          integer,
  owner             text NOT NULL,
  generation        bigint NOT NULL,
  accepted          boolean NOT NULL,
  reason            text,
  current_generation bigint,
  station_sum_after integer,
  station_limit     integer,
  fencing           boolean NOT NULL,
  at                timestamptz NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX operation_history_op ON operation_history (op_id) WHERE op_id IS NOT NULL;
