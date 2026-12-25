#!/bin/sh
# Rolling update (О6.4): replace the services ONE BY ONE with the image tag APP_TAG; the next one
# is replaced only when the new one answers GET /ready. Based on the script of the course kit.
#   APP_TAG=v2 sh tools/rolling-update.sh                       # app-a, then app-b
#   APP_TAG=v2 sh tools/rolling-update.sh worker gateway-a gateway-b
# `docker compose up` sends SIGTERM to the old container and waits stop_grace_period (30 s):
# the process drains (see backend/app/core/serve.py) and exits by itself. nginx finds the new
# container through the Docker DNS (`resolve` in configs/nginx/nginx.conf), no reload is needed.
set -eu
cd "$(dirname "$0")/.."
SERVICES="${*:-app-a app-b}"
CURL_IMAGE="curlimages/curl:8.10.1"

wait_ready() {
  svc="$1"
  net="$(docker inspect -f '{{range $name, $v := .NetworkSettings.Networks}}{{$name}} {{end}}' "$(docker compose ps -q "$svc")" | cut -d' ' -f1)"
  i=0
  while [ "$i" -lt 60 ]; do
    if docker run --rm --network "$net" "$CURL_IMAGE" -fsS -m 2 "http://$svc:8000/ready" >/dev/null 2>&1; then
      echo "  $svc is ready"
      return 0
    fi
    i=$((i + 1))
    sleep 1
  done
  echo "  $svc is NOT ready after 60 s - stopping here; the other instances still serve" >&2
  exit 1
}

echo "rolling update to image tag ${APP_TAG:-dev}: $SERVICES"
for svc in $SERVICES; do
  echo "replacing $svc"
  docker compose up -d --no-deps --no-build --force-recreate "$svc" 2>&1 | grep -v "buildx" || true
  case "$svc" in
    app-*|gateway-*) wait_ready "$svc"; sleep 3 ;;  # 3 s: nginx re-resolves the name (valid=2s)
    *) sleep 2 ;;
  esac
done
echo "done: $SERVICES replaced"
