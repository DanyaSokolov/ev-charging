-- Web ЛР5: одноразові квитки WebSocket, пов'язані із сесією входу.
CREATE TABLE ws_ticket (
  ticket_hash     text PRIMARY KEY,
  user_id         text NOT NULL REFERENCES app_user (id),
  auth_session_id text NOT NULL REFERENCES auth_session (id) ON DELETE CASCADE,
  created_at      timestamptz NOT NULL DEFAULT now(),
  expires_at      timestamptz NOT NULL,
  used_at         timestamptz
);
