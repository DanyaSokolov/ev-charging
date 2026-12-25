-- Web ЛР3: непрозорий токен; на сервері зберігається лише SHA-256 від токена.
CREATE TABLE auth_session (
  id         text PRIMARY KEY,
  token_hash text NOT NULL UNIQUE,
  user_id    text NOT NULL REFERENCES app_user (id),
  created_at timestamptz NOT NULL DEFAULT now(),
  expires_at timestamptz NOT NULL
);
CREATE INDEX auth_session_expires ON auth_session (expires_at);
