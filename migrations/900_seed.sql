-- Демодані для клієнта, дослідів і засобу check. Облікові записи Web:
--   --user driver1=driver1:driver1-pass --user driver2=driver2:driver2-pass --user staff=operator:operator-pass
-- peak01..peak10 / peak-pass - десять водіїв досліду картки (10 стартів по 30 кВт, ліміт 150 кВт).
-- Хеші паролів - bcrypt (pgcrypto). test-* і st-unsafe - окремі дані небезпечних режимів.

INSERT INTO app_user (id, login, name, password_hash, role) VALUES
  ('u-driver1', 'driver1', 'Олена Коваль', crypt('driver1-pass', gen_salt('bf', 6)), 'user'),
  ('u-driver2', 'driver2', 'Андрій Мельник', crypt('driver2-pass', gen_salt('bf', 6)), 'user'),
  ('u-operator', 'operator', 'Оксана Бондар', crypt('operator-pass', gen_salt('bf', 6)), 'staff');

INSERT INTO app_user (id, login, name, password_hash, role)
SELECT 'u-peak' || lpad(i::text, 2, '0'), 'peak' || lpad(i::text, 2, '0'), 'Водій ' || i,
       crypt('peak-pass', gen_salt('bf', 6)), 'user'
FROM generate_series(1, 10) AS i;

-- станція, адреса, ліміт потужності (кВт)
WITH demo (id, address, limit_kw) AS (VALUES
  ('st-demo', 'Харків, просп. Науки, 14', 6000),            -- звичайна робота й навантаження Web
  ('st-peak', 'Харків, вул. Сумська, 25', 150),             -- дослід картки: 10 стартів по 30 кВт
  ('st-one', 'Харків, майдан Свободи, 5', 50),              -- один пост: гонка за пост
  ('st-night', 'Харків, вул. Клочківська, 190', 300),       -- тариф за годинами доби (Web ЛР6)
  ('st-unsafe', 'Тестова: Web без захисту інваріанта поста', 150),
  ('st-highway', 'Траса М-03, 480-й км', 1000000),          -- перевірка DPC: ліміт не заважає навантаженню
  ('st-city', 'Харків, вул. Полтавський Шлях, 56', 150),    -- DPC: інваріант у захищеному режимі
  ('test-unprotected', 'Тестова: DPC без синхронізації', 150),
  ('st-balance', 'Харків, вул. Героїв Праці, 9', 200),      -- DPC ЛР6: балансувальник потужності
  ('test-nofence', 'Тестова: DPC без перевірки покоління', 200)
), s AS (
  INSERT INTO station (id, address) SELECT id, address FROM demo
)
INSERT INTO station_power (station_id, limit_kw) SELECT id, limit_kw FROM demo;

INSERT INTO connector (id, station_id, max_kw)
SELECT 'c-demo-' || lpad(i::text, 3, '0'), 'st-demo', 50 FROM generate_series(1, 400) AS i;
INSERT INTO connector (id, station_id, max_kw)
SELECT 'c-peak-' || lpad(i::text, 2, '0'), 'st-peak', 50 FROM generate_series(1, 10) AS i;
INSERT INTO connector (id, station_id, max_kw) VALUES
  ('c-one', 'st-one', 50),
  ('c-unsafe', 'st-unsafe', 50),
  ('c-night-1', 'st-night', 150),
  ('c-night-2', 'st-night', 150),
  ('c-night-3', 'st-night', 150),
  ('c-service-demo', 'st-night', 50);

-- ліміти постів, які розподіляє балансувальник (DPC ЛР6)
INSERT INTO post_limit (station_id, post_id, limit_kw)
SELECT s, p, 50 FROM (VALUES ('st-balance'), ('test-nofence')) AS st (s), (VALUES ('p1'), ('p2'), ('p3'), ('p4')) AS po (p);
