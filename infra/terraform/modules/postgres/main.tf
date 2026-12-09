resource "random_password" "admin" {
  length  = 32
  special = false
}

resource "azurerm_private_dns_zone" "pg" {
  name                = "${var.name}.private.postgres.database.azure.com"
  resource_group_name = var.rg_name
  tags                = var.tags
}

resource "azurerm_private_dns_zone_virtual_network_link" "pg" {
  name                  = "link-pg"
  resource_group_name   = var.rg_name
  private_dns_zone_name = azurerm_private_dns_zone.pg.name
  virtual_network_id    = var.vnet_id
}

resource "azurerm_postgresql_flexible_server" "this" {
  name                          = "psql-${var.name}"
  resource_group_name           = var.rg_name
  location                      = var.location
  version                       = "16"
  delegated_subnet_id           = var.subnet_id
  private_dns_zone_id           = azurerm_private_dns_zone.pg.id
  public_network_access_enabled = false
  administrator_login           = "pgadmin"
  administrator_password        = random_password.admin.result
  sku_name                      = var.sku_name
  storage_mb                    = var.storage_mb
  auto_grow_enabled             = true
  zone                          = "1"
  backup_retention_days         = var.backup_retention_days
  geo_redundant_backup_enabled  = var.geo_redundant_backup

  dynamic "high_availability" {
    for_each = var.ha_enabled ? [1] : []
    content {
      mode                      = "ZoneRedundant"
      standby_availability_zone = "2"
    }
  }

  tags       = var.tags
  depends_on = [azurerm_private_dns_zone_virtual_network_link.pg]

  lifecycle {
    ignore_changes = [zone, high_availability[0].standby_availability_zone]
  }
}

resource "azurerm_postgresql_flexible_server_database" "this" {
  for_each  = toset(var.databases)
  name      = each.value
  server_id = azurerm_postgresql_flexible_server.this.id
  charset   = "UTF8"
  collation = "en_US.utf8"
}

# Bật PgBouncer tích hợp: Airflow/MLflow/Superset mở nhiều connection
# resource "azurerm_postgresql_flexible_server_configuration" "pgbouncer" {
#   name      = "pgbouncer.enabled"
#   server_id = azurerm_postgresql_flexible_server.this.id
#   value     = "true"
# }

resource "azurerm_key_vault_secret" "admin_password" {
  name         = "pg-admin-password"
  value        = random_password.admin.result
  key_vault_id = var.key_vault_id
  depends_on   = [var.depends_on_kv_role]
}

# ---- Mật khẩu cho từng ứng dụng (thay cho dùng chung tài khoản admin) ----
resource "random_password" "app" {
  for_each = toset(var.app_roles)
  length   = 32
  special  = false # tránh ký tự cần escape trong URL kết nối
}

resource "azurerm_key_vault_secret" "app_password" {
  for_each     = toset(var.app_roles)
  name         = "pg-${each.key}-password"
  value        = random_password.app[each.key].result
  key_vault_id = var.key_vault_id
  depends_on   = [var.depends_on_kv_role]
}
