-- Web ЛР6, крок «розширення» (expand): тариф, що залежить від години доби.
-- Старі стовпці (station.price_minor_per_kwh) залишаються: попередня версія сервера й режим
-- із вимкненим прапорцем і далі рахують вартість за єдиною ціною.
CREATE EXTENSION IF NOT EXISTS btree_gist;

CREATE TABLE tariff_period (
  id                  bigserial PRIMARY KEY,
  station_id          text NOT NULL REFERENCES station (id),
  start_hour          integer NOT NULL CHECK (start_hour BETWEEN 0 AND 23),
  end_hour            integer NOT NULL CHECK (end_hour BETWEEN 1 AND 24),
  price_minor_per_kwh integer NOT NULL CHECK (price_minor_per_kwh >= 0),
  CHECK (start_hour < end_hour),
  -- години [start_hour, end_hour) однієї станції не перетинаються
  EXCLUDE USING gist (station_id WITH =, int4range(start_hour, end_hour) WITH &&)
);

ALTER TABLE charge_session
  ADD COLUMN pricing        text CHECK (pricing IN ('flat', 'tod')),
  ADD COLUMN cost_breakdown jsonb;

CREATE TABLE feature_flag (
  name       text PRIMARY KEY,
  enabled    boolean NOT NULL DEFAULT false,
  updated_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO feature_flag (name, enabled) VALUES ('tod_tariff', false);
