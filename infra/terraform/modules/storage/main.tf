resource "azurerm_storage_account" "this" {
  name                            = var.name
  resource_group_name             = var.rg_name
  location                        = var.location
  account_kind                    = "StorageV2"
  account_tier                    = "Standard"
  account_replication_type        = var.replication
  is_hns_enabled                  = true
  min_tls_version                 = "TLS1_2"
  https_traffic_only_enabled      = true
  allow_nested_items_to_be_public = false
  shared_access_key_enabled       = false # chỉ Entra ID / Workload Identity

  network_rules {
    default_action = var.restrict_network ? "Deny" : "Allow"
    bypass         = ["AzureServices"]
  }

  blob_properties {
    delete_retention_policy { days = 14 }
    container_delete_retention_policy { days = 14 }
  }
  tags = var.tags
}

# Dùng storage_account_id để tạo container qua management plane (không cần truy cập data plane)
resource "azurerm_storage_container" "this" {
  for_each              = toset(var.containers)
  name                  = each.value
  storage_account_id    = azurerm_storage_account.this.id
  container_access_type = "private"
}

resource "azurerm_storage_management_policy" "lifecycle" {
  storage_account_id = azurerm_storage_account.this.id

  rule {
    name    = "validated-tiering"
    enabled = true
    filters {
      prefix_match = ["validated-events/"]
      blob_types   = ["blockBlob"]
    }
    actions {
      base_blob {
        tier_to_cool_after_days_since_modification_greater_than    = 30
        tier_to_archive_after_days_since_modification_greater_than = 180
      }
    }
  }

  rule {
    name    = "invalid-expiry"
    enabled = true
    filters {
      prefix_match = ["invalidated-events/"]
      blob_types   = ["blockBlob"]
    }
    actions {
      base_blob { delete_after_days_since_modification_greater_than = 90 }
    }
  }
}

resource "azurerm_private_endpoint" "this" {
  for_each            = var.private_endpoint ? toset(["blob", "dfs"]) : toset([])
  name                = "pe-${var.name}-${each.key}"
  location            = var.location
  resource_group_name = var.rg_name
  subnet_id           = var.pe_subnet_id
  private_service_connection {
    name                           = each.key
    private_connection_resource_id = azurerm_storage_account.this.id
    subresource_names              = [each.key]
    is_manual_connection           = false
  }
  private_dns_zone_group {
    name                 = "default"
    private_dns_zone_ids = [var.dns_zone_ids[each.key]]
  }
  tags = var.tags
}
