#!/usr/bin/env sh
set -eu
ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$ROOT"

echo '==> Swing Cockpit V3.3.4.1 fresh installation'
command -v docker >/dev/null 2>&1 || { echo 'Docker is not installed.' >&2; exit 1; }
docker compose version

created=0
if [ ! -f .env ]; then
  cp .env.example .env
  created=1
  echo 'Created .env from .env.example.'
fi
mkdir -p data/backups data/reports cache
[ -f data/universe.csv ] || { echo 'data/universe.csv is missing.' >&2; exit 1; }

if [ "${1:-}" = '--initialize-only' ] || [ "$created" -eq 1 ]; then
  echo 'Edit .env: set DASH_PASS (12+ characters) and LEEWAY_TOKEN, then rerun without --initialize-only.'
  exit 0
fi

env_value() { sed -n "s/^$1=//p" .env | head -n 1; }
pass=$(env_value DASH_PASS)
token=$(env_value LEEWAY_TOKEN)
port=$(env_value HOST_PORT); port=${port:-8050}
[ ${#pass} -ge 12 ] && ! printf '%s' "$pass" | grep -q '^CHANGE_ME' || { echo 'DASH_PASS is missing, a placeholder, or too short.' >&2; exit 1; }
[ -n "$token" ] || { echo 'LEEWAY_TOKEN is empty.' >&2; exit 1; }

docker compose config --quiet
docker compose build cockpit tools
docker compose run --rm --no-deps tools python -m pytest -c /app/pytest.ini /app/tests -q
docker compose up -d cockpit

url="http://127.0.0.1:$port/healthz"
echo "==> Waiting for $url"
healthy=0
i=0
while [ "$i" -lt 60 ]; do
  headers=$(mktemp)
  if curl -fsS -D "$headers" -o /dev/null "$url" 2>/dev/null && grep -qi '^X-Swing-Cockpit-Version: 3\.3\.4\.1' "$headers"; then
    healthy=1
    rm -f "$headers"
    break
  fi
  rm -f "$headers"
  i=$((i + 1))
  sleep 5
done
if [ "$healthy" -ne 1 ]; then
  docker compose logs --tail 200 cockpit
  echo 'Health/version check failed.' >&2
  exit 1
fi

echo 'FRESH INSTALL PASSED'
echo "Open http://127.0.0.1:$port/live"
