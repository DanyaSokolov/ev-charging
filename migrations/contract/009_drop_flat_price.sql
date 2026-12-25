-- Web ЛР6, крок «скорочення» (contract). НЕ застосовується автоматично: після нього версія 1
-- сервера не запуститься, тобто це межа повернення. Застосовувати вручну, коли версії 1 і подій
-- схеми v1 більше немає:  psql "$DATABASE_URL" -f migrations/contract/009_drop_flat_price.sql
ALTER TABLE station DROP COLUMN price_minor_per_kwh;
