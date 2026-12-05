# CHƯA validate được trong sandbox: kiểm tra tên thuộc tính của azurerm_managed_redis
# với phiên bản provider đang dùng bằng `terraform validate`.
resource "azurerm_managed_redis" "this" {
  count                     = var.enabled ? 1 : 0
  name                      = "redis-${var.name}"
  resource_group_name       = var.rg_name
  location                  = var.location
  sku_name                  = var.sku_name
  high_availability_enabled = var.ha_enabled
  public_network_access     = "Disabled"

  default_database {
    access_keys_authentication_enabled = true # Feast chưa hỗ trợ Entra auth cho Redis
    clustering_policy                  = "EnterpriseCluster"
  }
  tags = var.tags
}

resource "azurerm_private_endpoint" "this" {
  count               = var.enabled ? 1 : 0
  name                = "pe-redis-${var.name}"
  location            = var.location
  resource_group_name = var.rg_name
  subnet_id           = var.pe_subnet_id
  private_service_connection {
    name                           = "redis"
    private_connection_resource_id = azurerm_managed_redis.this[0].id
    subresource_names              = ["redisEnterprise"]
    is_manual_connection           = false
  }
  private_dns_zone_group {
    name                 = "default"
    private_dns_zone_ids = [var.dns_zone_id]
  }
  tags = var.tags
}

resource "azurerm_key_vault_secret" "key" {
  count        = var.enabled ? 1 : 0
  name         = "redis-primary-key"
  value        = azurerm_managed_redis.this[0].default_database[0].primary_access_key
  key_vault_id = var.key_vault_id
  depends_on   = [var.depends_on_kv_role]
}
