#!/usr/bin/env sh
set -eu
ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$ROOT"
[ -f .env ] || { echo '.env is missing.' >&2; exit 1; }
port=$(sed -n 's/^HOST_PORT=//p' .env | head -n 1); port=${port:-8050}
url="http://127.0.0.1:$port/healthz"

docker compose ps
headers=$(mktemp)
trap 'rm -f "$headers"' EXIT
curl -fsS -D "$headers" -o /dev/null "$url"
grep -qi '^X-Swing-Cockpit-Version: 3\.3\.4\.1' "$headers" || { echo 'Wrong or missing release header.' >&2; exit 1; }
docker compose run --rm --no-deps tools python -m pytest -c /app/pytest.ini /app/tests -q
docker compose run --rm --no-deps tools python /app/cockpit_ops.py verify --db /data/cockpit.db
echo 'VERIFICATION PASSED'
