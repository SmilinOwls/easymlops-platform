# Secret ghép sẵn cho Airflow + Redis trong cluster (Giai đoạn 4).
# Mật khẩu từng role Postgres do module postgres sinh; ở đây chỉ ghép thành chuỗi kết nối.

resource "random_password" "fernet" {
  length  = 32
  special = false
}

resource "random_password" "airflow_webserver" {
  length  = 32
  special = false
}

resource "random_password" "redis_incluster" {
  length  = 32
  special = false
}

locals {
  pg_host = module.postgres.fqdn
  pg_pw   = module.postgres.app_passwords

  # for_each không nhận map chứa giá trị sensitive => tách danh sách tên (không nhạy cảm) và bảng giá trị
  kv_secret_names = [
    "airflow-metadata-connection",
    "airflow-conn-postgres-dwh",
    "airflow-fernet-key",
    "airflow-webserver-secret-key",
    "redis-incluster-password",
    "mlflow-backend-uri",
  ]

  kv_secret_values = {
    "airflow-metadata-connection" = "postgresql+psycopg2://airflow:${local.pg_pw["airflow"]}@${local.pg_host}:5432/airflow?sslmode=require"
    "airflow-conn-postgres-dwh"   = "postgres://dwh:${local.pg_pw["dwh"]}@${local.pg_host}:5432/dwh?sslmode=require"
    # Fernet key = base64 url-safe của đúng 32 byte
    "airflow-fernet-key"           = replace(replace(base64encode(random_password.fernet.result), "+", "-"), "/", "_")
    "airflow-webserver-secret-key" = random_password.airflow_webserver.result
    "redis-incluster-password"     = random_password.redis_incluster.result
    "mlflow-backend-uri"           = "postgresql://mlflow:${local.pg_pw["mlflow"]}@${local.pg_host}:5432/mlflow?sslmode=require"
  }
}

resource "azurerm_key_vault_secret" "composed" {
  for_each     = toset(local.kv_secret_names)
  name         = each.key
  value        = local.kv_secret_values[each.key]
  key_vault_id = module.keyvault.id
  depends_on   = [module.keyvault]
}
