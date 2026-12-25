#!/usr/bin/env bash
# The benchmark's Postgres: one container, one fixed configuration for every
# variant. Runs on the build box.
#
#   pg.sh up | down | psql [ARGS...] | wait
set -euo pipefail

NAME=${PERF_PG_NAME:-perf-pg}
PORT=${PERF_PG_PORT:-55432}
VOLUME=${NAME}-data
IMAGE=public.ecr.aws/docker/library/postgres:16-alpine@sha256:38fc304aa5b136f221507ef048367b45c83eb46f171b72bb944de128966a79d6
DOCKER=${DOCKER:-docker}

case ${1:-} in
up)
  $DOCKER volume create "$VOLUME" >/dev/null
  $DOCKER run -d --name "$NAME" --shm-size=8g -p "127.0.0.1:$PORT:5432" \
    -e POSTGRES_PASSWORD=perf -v "$VOLUME:/var/lib/postgresql/data" "$IMAGE" \
    -c shared_buffers=4GB -c effective_cache_size=24GB -c work_mem=16MB \
    -c maintenance_work_mem=1GB -c max_connections=700 \
    -c shared_preload_libraries=pg_stat_statements \
    -c pg_stat_statements.track=all -c pg_stat_statements.max=10000 \
    -c track_io_timing=on -c track_activity_query_size=4096 \
    -c synchronous_commit=on -c max_wal_size=8GB -c checkpoint_timeout=15min \
    -c random_page_cost=1.1 -c log_autovacuum_min_duration=0 \
    -c log_min_duration_statement=-1 >/dev/null
  "$0" wait
  for role in perf_fg perf_bg; do
    "$0" psql -q -c "CREATE ROLE $role LOGIN SUPERUSER PASSWORD 'perf'"
  done
  ;;
wait)
  for _ in $(seq 1 60); do
    $DOCKER exec "$NAME" pg_isready -U postgres -q && \
      $DOCKER exec "$NAME" psql -U postgres -tAc 'SELECT 1' >/dev/null 2>&1 && exit 0
    sleep 1
  done
  echo "postgres did not come up" >&2
  exit 1
  ;;
psql)
  shift
  $DOCKER exec -i "$NAME" psql -U postgres -v ON_ERROR_STOP=1 "$@"
  ;;
down)
  $DOCKER rm -f "$NAME" >/dev/null 2>&1 || true
  $DOCKER volume rm "$VOLUME" >/dev/null 2>&1 || true
  ;;
*)
  echo "usage: $0 up|down|psql|wait" >&2
  exit 2
  ;;
esac
