#!/bin/sh
# Every check of the Web part with one command. The stand must be up
# (docker compose --profile web up -d --build); for lab 6 the images ev-charging-joint:v1 and :v2
# must exist (README, section 5). The output of each step is saved to results/web/.
#   sh experiments/web/run_all.sh            # everything (about 25 minutes; `contract` needs npx)
#   sh experiments/web/run_all.sh lab2 lab5  # chosen steps
set -u
cd "$(dirname "$0")/../.."
mkdir -p results/web
STEPS="${*:-contract unit lab1 lab2 unsafe lab3 lab4 lab5 client ui lab6}"
failed=""

step() {
  name="$1"; shift
  echo "##### $name: $*"
  if "$@" > "results/web/$name.txt" 2>&1; then
    grep -E "^Підсумок|passed|valid" "results/web/$name.txt" | tail -n 1
  else
    tail -n 6 "results/web/$name.txt"
    failed="$failed $name"
  fi
}

py() { (cd experiments/web && uv run --quiet python "$@"); }

for s in $STEPS; do
  case "$s" in
    contract) step contract npx --yes @redocly/cli@latest lint openapi.yaml ;;
    unit)   step unit sh -c 'cd backend && uv run --quiet pytest -v tests/test_web_pricing.py tests/test_web_rules.py' ;;
    unsafe) step unsafe sh experiments/web/unsafe_mode.sh ;;
    client) step client py lab_client.py ;;
    ui)     step ui sh -c 'cd experiments/web && uv run --quiet --with playwright python ui_check.py' ;;
    lab*)   step "$s" py "$s.py" ;;
    *)      echo "unknown step $s"; failed="$failed $s" ;;
  esac
done

if [ -n "$failed" ]; then
  echo "FAILED:$failed"
  exit 1
fi
echo "all steps passed: $STEPS"
