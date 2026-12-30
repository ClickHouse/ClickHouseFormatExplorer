#!/bin/sh
# Start ClickHouse with the entrypoint of the base image. Images before 27.1
# have /entrypoint.sh. Later images have the entrypoint in the binary.
set -e

if [ -x /entrypoint.sh ]; then
    exec /entrypoint.sh
fi

exec /usr/bin/clickhouse docker-init
