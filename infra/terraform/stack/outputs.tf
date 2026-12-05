# Các giá trị này được dán vào gitops/apps/*/overlays/<env>/ (xem README)
output "tenant_id"             { value = data.azurerm_client_config.current.tenant_id }
output "aks_name"              { value = module.aks.name }
output "resource_group"        { value = azurerm_resource_group.this.name }
output "acr_login_server"      { value = module.acr.login_server }
output "key_vault_name"        { value = module.keyvault.name }
output "storage_account"       { value = module.storage.name }
output "postgres_fqdn"         { value = module.postgres.fqdn }
output "redis_hostname"        { value = module.redis.hostname } # null nếu tắt Redis managed
output "workload_client_ids"   { value = module.identity.client_ids }
