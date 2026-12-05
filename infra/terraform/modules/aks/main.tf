resource "azurerm_kubernetes_cluster" "this" {
  name                = "aks-${var.name}"
  location            = var.location
  resource_group_name = var.rg_name
  dns_prefix          = var.name
  kubernetes_version  = var.kubernetes_version
  sku_tier            = var.sku_tier

  private_cluster_enabled   = var.private_cluster
  private_dns_zone_id       = var.private_cluster ? "System" : null
  local_account_disabled    = var.enable_aad_rbac
  oidc_issuer_enabled       = true
  workload_identity_enabled = true
  azure_policy_enabled      = var.azure_policy

  automatic_upgrade_channel = var.upgrade_channel == "none" ? null : var.upgrade_channel
  node_os_upgrade_channel   = var.node_os_upgrade_channel

  identity { type = "SystemAssigned" }

  default_node_pool {
    name                         = "system"
    vm_size                      = var.system_pool.vm_size
    vnet_subnet_id               = var.subnet_id
    zones                        = length(var.system_pool.zones) > 0 ? var.system_pool.zones : null
    node_labels                  = var.system_labels
    auto_scaling_enabled         = true
    min_count                    = var.system_pool.min
    max_count                    = var.system_pool.max
    only_critical_addons_enabled = var.system_critical_only
    temporary_name_for_rotation  = "systmp"
    upgrade_settings { max_surge = "33%" }
  }

  network_profile {
    network_plugin      = "azure"
    network_plugin_mode = "overlay"
    network_data_plane  = "cilium"
    network_policy      = "cilium"
    pod_cidr            = "10.244.0.0/16"
    service_cidr        = "10.200.0.0/16"
    dns_service_ip      = "10.200.0.10"
    load_balancer_sku   = "standard"
  }

  dynamic "azure_active_directory_role_based_access_control" {
    for_each = var.enable_aad_rbac ? [1] : []
    content {
      azure_rbac_enabled     = true
      admin_group_object_ids = var.admin_group_ids
    }
  }

  dynamic "api_server_access_profile" {
    for_each = (!var.private_cluster && length(var.api_authorized_ips) > 0) ? [1] : []
    content { authorized_ip_ranges = var.api_authorized_ips }
  }

  key_vault_secrets_provider {
    secret_rotation_enabled = true
  }

  node_provisioning_profile {
    mode = "Manual"
  }

  tags = var.tags
}

resource "azurerm_kubernetes_cluster_node_pool" "this" {
  for_each              = var.pools
  name                  = each.key
  kubernetes_cluster_id = azurerm_kubernetes_cluster.this.id
  vm_size               = each.value.vm_size
  vnet_subnet_id        = var.subnet_id
  zones                 = length(each.value.zones) > 0 ? each.value.zones : null
  auto_scaling_enabled  = true
  min_count             = each.value.min
  max_count             = each.value.max
  node_labels           = each.value.labels
  node_taints           = each.value.taints
  priority              = each.value.spot ? "Spot" : "Regular"
  eviction_policy       = each.value.spot ? "Delete" : null
  spot_max_price        = each.value.spot ? -1 : null
  upgrade_settings { max_surge = "33%" }
  tags = var.tags
}

# Kubelet kéo image từ ACR bằng managed identity, không dùng imagePullSecret
resource "azurerm_role_assignment" "acr_pull" {
  scope                = var.acr_id
  role_definition_name = "AcrPull"
  principal_id         = azurerm_kubernetes_cluster.this.kubelet_identity[0].object_id
}
