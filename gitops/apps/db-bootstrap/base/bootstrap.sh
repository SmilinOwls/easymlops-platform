#!/bin/sh
# Idempotent: tạo role ứng dụng, gán owner cho database, tạo schema và quyền đọc cho feast.
# Mật khẩu lấy từ Key Vault (mount CSI) do Terraform sinh; chạy lại để xoay mật khẩu.
set -eu
: "${PG_HOST:?cần PG_HOST}"

export PGSSLMODE=require PGHOST="$PG_HOST" PGUSER=pgadmin PGDATABASE=postgres
PGPASSWORD="$(cat /mnt/secrets/pg-admin-password)"
export PGPASSWORD

# role:database
for pair in airflow:airflow mlflow:mlflow superset:superset dwh:dwh feast:feast_registry; do
  role="${pair%%:*}"
  db="${pair##*:}"
  pw="$(cat "/mnt/secrets/pg-${role}-password")"
  echo "== role ${role} -> database ${db}"
  psql -v ON_ERROR_STOP=1 -v role="$role" -v db="$db" -v pw="$pw" <<'SQL'
SELECT format('CREATE ROLE %I LOGIN', :'role')
 WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = :'role') \gexec
SELECT format('ALTER ROLE %I WITH LOGIN PASSWORD %L', :'role', :'pw') \gexec
SELECT format('GRANT %I TO CURRENT_USER', :'role') \gexec
SELECT format('ALTER DATABASE %I OWNER TO %I', :'db', :'role') \gexec
SQL
done

echo "== schema trong database dwh"
PGDATABASE=dwh psql -v ON_ERROR_STOP=1 <<'SQL'
CREATE SCHEMA IF NOT EXISTS dwh AUTHORIZATION dwh;
CREATE SCHEMA IF NOT EXISTS feature_store AUTHORIZATION dwh;
GRANT USAGE ON SCHEMA dwh, feature_store TO feast;
GRANT SELECT ON ALL TABLES IN SCHEMA dwh, feature_store TO feast;
ALTER DEFAULT PRIVILEGES FOR ROLE dwh IN SCHEMA dwh, feature_store GRANT SELECT ON TABLES TO feast;
SQL

echo "== schema public trong database airflow"

PGDATABASE=airflow psql -v ON_ERROR_STOP=1 <<'SQL'
GRANT USAGE, CREATE ON SCHEMA public TO airflow;
SQL

echo "== schema public trong database mlflow"
PGDATABASE=mlflow psql -v ON_ERROR_STOP=1 <<'SQL'
GRANT USAGE, CREATE ON SCHEMA public TO mlflow;
SQL

echo "== schema public trong database feast_registry"
PGDATABASE=feast_registry psql -v ON_ERROR_STOP=1 <<'SQL'
GRANT USAGE, CREATE ON SCHEMA public TO feast;
SQL

echo "db-bootstrap: xong"
