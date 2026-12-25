-- DPC ЛР5: фіналізовані результати потокової задачі. Ключ (station_id, window_start) робить запис
-- ідемпотентним: повтор мікропакета оновлює той самий рядок (upsert), а не додає другий.
CREATE TABLE panel_window (
  station_id   text NOT NULL,
  window_start timestamptz NOT NULL,
  window_end   timestamptz NOT NULL,
  avg_kw       double precision NOT NULL,
  minutes      integer NOT NULL,
  batch_id     bigint NOT NULL,
  written_at   timestamptz NOT NULL DEFAULT now(),
  writes       integer NOT NULL DEFAULT 1,
  PRIMARY KEY (station_id, window_start)
);

-- Перебіг мікропакетів: межа часу подій, кількість вхідних рядків і відкинутих через запізнення.
CREATE TABLE stream_progress (
  run_id        text NOT NULL,
  batch_id      bigint NOT NULL,
  recorded_at   timestamptz NOT NULL DEFAULT now(),
  input_rows    bigint NOT NULL,
  watermark     timestamptz,
  max_event     timestamptz,
  dropped_late  bigint NOT NULL,
  dropped_dupes bigint NOT NULL,
  operators     text,
  PRIMARY KEY (run_id, batch_id)
);
