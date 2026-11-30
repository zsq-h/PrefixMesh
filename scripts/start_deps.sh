#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"
source scripts/process.sh
pg_bin="$(pg_config --bindir)"
pg_dir="${PREFIXMESH_PG_DATA:-/var/lib/postgresql/prefixmesh}"
pg_host=127.0.0.1
pg_port=15432
as_service_account() { (cd / && runuser -u postgres -- "$@"); }
if ! as_service_account "$pg_bin/postgres" --version >/dev/null 2>&1; then
  if [[ "$(stat -c '%a' /)" == 700 ]] && command -v setfacl >/dev/null; then
    setfacl -m u:postgres:--x /
  fi
  as_service_account "$pg_bin/postgres" --version >/dev/null
fi
if [[ ! -f "$pg_dir/PG_VERSION" ]]; then
  install -d -o postgres -g postgres -m 0700 "$pg_dir"
  as_service_account "$pg_bin/initdb" -D "$pg_dir" --auth-local=peer --auth-host=reject
  sed -i '1i host prefixmesh prefixmesh 127.0.0.1/32 trust' "$pg_dir/pg_hba.conf"
fi
if ! as_service_account "$pg_bin/pg_ctl" -D "$pg_dir" status >/dev/null; then
  as_service_account "$pg_bin/pg_ctl" -w -D "$pg_dir" -l "$pg_dir/server.log" -o "-h $pg_host -p $pg_port" start
fi
as_postgres() { as_service_account psql -X -p "$pg_port" -v ON_ERROR_STOP=1 "$@"; }
if [[ "$(as_postgres -Atqc "select count(*) from pg_roles where rolname='prefixmesh'")" == 0 ]]; then
  as_postgres -qc 'create role prefixmesh login'
fi
if [[ "$(as_postgres -Atqc "select count(*) from pg_database where datname='prefixmesh'")" == 0 ]]; then
  as_postgres -qc 'create database prefixmesh owner prefixmesh'
fi
psql -X -h "$pg_host" -p "$pg_port" -U prefixmesh -d prefixmesh -v ON_ERROR_STOP=1 -f scripts/init_db.sql
mkdir -p .runtime/redis
managed_start redis redis-server --bind 127.0.0.1 --port 16379 --protected-mode yes --appendonly yes --dir "$PREFIXMESH_ROOT/.runtime/redis"
for _ in $(seq 1 50); do
  if [[ "$(redis-cli -p 16379 ping 2>/dev/null)" == PONG ]] && managed_alive redis; then exit 0; fi
  sleep .1
done
cat .runtime/redis.log >&2
exit 1

