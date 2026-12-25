#!/bin/sh
# Lab 6 (О6.1), step "backfill": every station without tariff periods gets one period 0-24 with
# its flat price. It runs in small batches, each in its own short transaction, while the
# previous version keeps working (it does not read tariff_period at all). The script can be
# interrupted and started again: it only takes stations that still have no periods.
#   sh tools/backfill_tariffs.sh [batch size, default 2]
set -eu
cd "$(dirname "$0")/.."
BATCH="${1:-2}"
psql() { docker compose exec -T postgres psql -U app -X -q -At -v ON_ERROR_STOP=1 "$@"; }

total=0
while :; do
  done_now="$(psql -c "
    WITH todo AS (
      SELECT s.id, s.price_minor_per_kwh FROM station s
      WHERE NOT EXISTS (SELECT 1 FROM tariff_period t WHERE t.station_id = s.id)
      ORDER BY s.id LIMIT $BATCH FOR UPDATE OF s SKIP LOCKED
    ), ins AS (
      INSERT INTO tariff_period (station_id, start_hour, end_hour, price_minor_per_kwh)
      SELECT id, 0, 24, price_minor_per_kwh FROM todo RETURNING station_id
    )
    SELECT count(*) FROM ins")"
  [ "$done_now" = "0" ] && break
  total=$((total + done_now))
  echo "batch: $done_now station(s), total $total"
  sleep 0.2
done

# data check before the feature flag may be switched on: every station covers exactly 24 hours
bad="$(psql -c "
  SELECT count(*) FROM station s
  WHERE (SELECT coalesce(sum(t.end_hour - t.start_hour), 0) FROM tariff_period t WHERE t.station_id = s.id) <> 24")"
echo "backfilled $total station(s); stations without a full-day tariff: $bad"
[ "$bad" = "0" ]
