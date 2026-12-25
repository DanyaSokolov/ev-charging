#!/bin/sh
# Joint check Web + DPC with the kit load tool: N runs of experiments/joint/scenario.py one after
# another, then the state of the station power from the DPC API. The stand must be up
# (docker compose --profile web up -d). Results: results/joint/ (summary.json, requests.csv, power.json, stations.json).
#   sh experiments/joint/run.sh [runs, default 5]
set -eu
cd "$(dirname "$0")/../.."
RUNS="${1:-5}"
port() { v="$(grep -s "^$1=" .env | cut -d= -f2)"; echo "${v:-$2}"; }
WEB="http://localhost:$(port NGINX_PORT 8080)"
DPC="http://localhost:$(port API_PORT 8000)"
DPC_TOKEN="$(port API_TOKEN dev-token)"
WEB_TOKEN="$(curl -fsS "$WEB/v1/auth/login" -H 'Content-Type: application/json' \
  -d '{"login":"driver1","password":"driver1-pass"}' | sed 's/.*"access_token":"\([^"]*\)".*/\1/')"
export WEB_TOKEN DPC_TOKEN

rm -rf results/joint
mkdir -p results
uv run --no-project --python 3.14 python tools/workload/run.py experiments/joint/scenario.py \
  --base "web=$WEB" --base "dpc=$DPC" --env web_token=WEB_TOKEN --env dpc_token=DPC_TOKEN \
  --set station_id=st-demo --runs "$RUNS" --scenario-timeout 120 --out results/joint
curl -fsS -H "Authorization: Bearer $DPC_TOKEN" "$DPC/v1/station-power/st-demo" > results/joint/power.json
echo; echo "station power after the runs: $(cat results/joint/power.json)"
# "Live" load in the Web list comes from the last final window of the DPC stream panel (table
# panel_window); it is null until the stream job of DPC lab 5 has processed telemetry of a station.
curl -fsS -H "Authorization: Bearer $WEB_TOKEN" "$WEB/v1/stations" > results/joint/stations.json
echo "stations with live load from the DPC stream: $(grep -o '"id":"[^"]*","address":"[^"]*","tz":"[^"]*","limit_kw":[0-9]*,"allocated_kw":[0-9]*,"free_kw":[0-9]*,"load_kw":[0-9.]*' results/joint/stations.json | sed 's/"address.*"load_kw"/ load_kw/' | tr '\n' ' ')"
