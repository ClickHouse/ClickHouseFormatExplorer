#!/usr/bin/env bash
# Start a built image and check the web page, the ClickHouse HTTP path and the
# native capture path.
#
#   scripts/docker-smoke.sh [image]    # default image: rowbinary-explorer
set -euo pipefail

image="${1:-rowbinary-explorer}"
out="$(mktemp)"
container="$(docker run -d -p 127.0.0.1::80 "$image")"

cleanup() {
    status=$?
    if [ "$status" -ne 0 ]; then
        docker logs --tail 100 "$container" >&2 || true
    fi
    docker rm -f -v "$container" >/dev/null
    rm -f "$out"
    exit "$status"
}
trap cleanup EXIT

base="http://$(docker port "$container" 80/tcp)"

for _ in $(seq 60); do
    if curl -fsS "$base/clickhouse/ping" >/dev/null 2>&1; then
        break
    fi
    sleep 1
done

echo "Web page"
curl -fsS "$base/" | grep '<div id="root">' >/dev/null

echo "ClickHouse HTTP"
curl -fsS "$base/clickhouse/" --data-binary "SELECT version(), currentUser()"

echo "Native capture"
curl -fsS "$base/capture" --data-binary "SELECT 'smoke-test'" -o "$out"
grep -a 'smoke-test' "$out" >/dev/null

echo "OK"
