#!/bin/sh
# Chạy trong pod db-toolbox, xem restore-postgres.md.
#   restore-db.sh count   <host> <database>          đếm số dòng từng bảng (chỉ đọc)
#   restore-db.sh restore <host-nguồn> <database>    GHI ĐÈ database trên $PG_HOST bằng dữ liệu từ host nguồn
set -eu
cmd="${1:?count hoặc restore}" src="${2:?thiếu host}" db="${3:?thiếu database}"
: "${PG_HOST:?}" "${WORK:=/work}" "${SECRETS:=/mnt/secrets}"
export PGUSER=pgadmin PGSSLMODE="${PGSSLMODE:-require}" PGCONNECT_TIMEOUT=10
PGPASSWORD="$(cat "$SECRETS/pg-admin-password")"
export PGPASSWORD

case "$db" in
  airflow | mlflow | superset | dwh | feast_registry) ;;
  *) echo "database không hợp lệ: $db" >&2; exit 2 ;;
esac

count() {
  psql -h "$1" -d "$db" -v ON_ERROR_STOP=1 -At -F ' ' <<'SQL'
SELECT schemaname || '.' || tablename,
       (xpath('/row/c/text()', query_to_xml(format('SELECT count(*) AS c FROM %I.%I', schemaname, tablename), false, true, '')))[1]::text
FROM pg_tables WHERE schemaname NOT IN ('pg_catalog', 'information_schema') ORDER BY 1;
SQL
}

case "$cmd" in
  count) count "$src" ;;
  restore)
    [ "$src" != "$PG_HOST" ] || { echo "host nguồn trùng host đích" >&2; exit 2; }
    clients=$(psql -h "$PG_HOST" -d postgres -v ON_ERROR_STOP=1 -At -v db="$db" <<'SQL'
SELECT usename || ' ' || coalesce(client_addr::text, 'local') FROM pg_stat_activity
WHERE datname = :'db' AND usename IN ('airflow', 'mlflow', 'superset', 'dwh', 'feast');
SQL
    )
    if [ -n "$clients" ]; then
      printf 'Dừng: còn ứng dụng kết nối tới %s:\n%s\n' "$db" "$clients" >&2
      exit 3
    fi
    before="$WORK/$db-before-$(date -u +%Y%m%dT%H%M%SZ).dump"
    echo "== lưu dữ liệu hiện tại của đích vào $before"
    pg_dump -h "$PG_HOST" -d "$db" -Fc -f "$before"
    echo "== dump từ $src"
    pg_dump -h "$src" -d "$db" -Fc -f "$WORK/$db-restore.dump"
    echo "== khôi phục vào $PG_HOST (một transaction: lỗi thì không đổi gì)"
    pg_restore -h "$PG_HOST" -d "$db" --clean --if-exists --single-transaction --exit-on-error "$WORK/$db-restore.dump"
    count "$src" > "$WORK/count-src"
    count "$PG_HOST" > "$WORK/count-dst"
    if ! cmp -s "$WORK/count-src" "$WORK/count-dst"; then
      echo "LỖI: số dòng nguồn và đích khác nhau, so $WORK/count-src với $WORK/count-dst" >&2
      exit 4
    fi
    echo "== xong, số dòng khớp ($(wc -l < "$WORK/count-dst") bảng)"
    ;;
  *) echo "lệnh không hợp lệ: $cmd" >&2; exit 2 ;;
esac
