resource "azurerm_user_assigned_identity" "this" {
  for_each            = var.workloads
  name                = "id-${var.name}-${each.key}"
  location            = var.location
  resource_group_name = var.rg_name
  tags                = var.tags
}

resource "azurerm_federated_identity_credential" "this" {
  for_each                  = var.workloads
  name                      = "fic-${each.key}"
  user_assigned_identity_id = azurerm_user_assigned_identity.this[each.key].id
  issuer                    = var.oidc_issuer_url
  subject                   = "system:serviceaccount:${each.value.namespace}:${each.value.service_account}"
  audience                  = ["api://AzureADTokenExchange"]
}

# Least privilege: mỗi workload chỉ đọc được các secret của chính nó
locals {
  secret_grants = merge([
    for w, v in var.workloads : {
      for s in v.secrets : "${w}/${s}" => { workload = w, secret = s }
    }
  ]...)
}

resource "azurerm_role_assignment" "kv" {
  for_each             = local.secret_grants
  scope                = var.secret_ids[each.value.secret]
  role_definition_name = "Key Vault Secrets User"
  principal_id         = azurerm_user_assigned_identity.this[each.value.workload].principal_id
}

resource "azurerm_role_assignment" "storage" {
  for_each             = { for k, v in var.workloads : k => v if v.storage }
  scope                = var.storage_account_id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_user_assigned_identity.this[each.key].principal_id
}
