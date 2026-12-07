variable "name" { type = string }
variable "location" { type = string }
variable "rg_name" { type = string }
variable "vnet_id" { type = string }
variable "subnet_id" { type = string }
variable "key_vault_id" { type = string }
variable "sku_name" { type = string }
variable "storage_mb" { type = number }
variable "ha_enabled" { type = bool }
variable "backup_retention_days" { type = number }
variable "geo_redundant_backup" { type = bool }
variable "databases" {
  type    = list(string)
  default = ["airflow", "mlflow", "dwh", "superset", "feast_registry"]
}
variable "tags" { type = map(string) }
variable "depends_on_kv_role" {
  description = "Truyền role assignment của deployer để đảm bảo thứ tự tạo secret"
  type        = string
  default     = ""
}
variable "app_roles" {
  description = "Role ứng dụng: mật khẩu sinh ngẫu nhiên và lưu Key Vault; role được tạo bởi Job db-bootstrap"
  type        = list(string)
  default     = ["airflow", "mlflow", "superset", "dwh", "feast"]
}
