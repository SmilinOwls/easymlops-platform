resource "azurerm_container_registry" "this" {
  name                          = var.name
  resource_group_name           = var.rg_name
  location                      = var.location
  sku                           = var.sku
  admin_enabled                 = false
  anonymous_pull_enabled        = false
  public_network_access_enabled = true # AKS kéo qua kubelet identity; CI đẩy qua OIDC
  tags                          = var.tags
}
