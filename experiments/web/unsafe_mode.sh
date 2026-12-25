#!/bin/sh
# О2.1, comparison mode: restart both instances without the protection of the invariant, run the
# race for the single connector of the test station st-unsafe, then return the protected mode. From the project root:
#   sh experiments/web/unsafe_mode.sh
set -eu
cd "$(dirname "$0")/../.."
A="http://localhost:$(grep -s '^APP_A_PORT=' .env | cut -d= -f2 | grep . || echo 8001)"
B="http://localhost:$(grep -s '^APP_B_PORT=' .env | cut -d= -f2 | grep . || echo 8002)"
wait_up() { for i in $(seq 1 60); do curl -fs "$A/ready" >/dev/null && curl -fs "$B/ready" >/dev/null && return 0; sleep 1; done; return 1; }

INVARIANT_MODE=unsafe docker compose up -d --no-deps app-a app-b
wait_up
status=0
(cd experiments/web && uv run --quiet python unsafe.py) || status=$?
docker compose up -d --no-deps app-a app-b
wait_up
exit $status
