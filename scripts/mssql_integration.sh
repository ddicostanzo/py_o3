#!/usr/bin/env bash
# Run tests/test_o3_writer_mssql.py against a throwaway SQL Server container (issue #8).
# The server image ships ODBC Driver 18 and python3, so it doubles as the test client.
# Nothing is published on a host port; both containers and the network are removed on exit.
set -euo pipefail

IMAGE=mcr.microsoft.com/mssql/server:2022-latest
REPO=$(cd "$(dirname "$0")/.." && pwd)
TAG=py-o3-it-$$
SA_PASSWORD="It$(openssl rand -hex 16)!"
UV=$(command -v uv) || { echo "uv not found on PATH" >&2; exit 1; }

docker network create "$TAG" >/dev/null
trap 'docker rm -f "$TAG-db" >/dev/null 2>&1; docker network rm "$TAG" >/dev/null 2>&1' EXIT
docker run -d --rm --name "$TAG-db" --network "$TAG" -e ACCEPT_EULA=Y -e MSSQL_SA_PASSWORD="$SA_PASSWORD" \
  "$IMAGE" >/dev/null

for i in $(seq 60); do  # bounded: ~2 min for the server to accept logins
  docker exec "$TAG-db" /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P "$SA_PASSWORD" -Q "SELECT 1" \
    >/dev/null 2>&1 && break
  [ "$i" = 60 ] && { echo "SQL Server did not start" >&2; exit 1; }
  sleep 2
done

# Read-only repo mount; the copy leaves out .env, .venv and .git so the host venv and secrets stay untouched.
docker run --rm --network "$TAG" --user root --entrypoint bash \
  -v "$REPO":/src:ro -v "$UV":/usr/local/bin/uv:ro \
  -e PY_O3_IT_MSSQL_HOST="$TAG-db" -e PY_O3_IT_MSSQL_PASSWORD="$SA_PASSWORD" \
  "$IMAGE" -c 'mkdir /work && tar -C /src --exclude=./.env --exclude=./.venv --exclude=./.git -cf - . | tar -C /work -xf - \
    && cd /work && uv run -q --extra dev pytest -q --tb=short -rs tests/test_o3_writer_mssql.py "$@"' bash "$@"
