output "fqdn" { value = azurerm_postgresql_flexible_server.this.fqdn }
output "admin_login" { value = azurerm_postgresql_flexible_server.this.administrator_login }
output "databases" { value = var.databases }
output "app_passwords" {
  value     = { for k, p in random_password.app : k => p.result }
  sensitive = true
}
# Tên secret -> resource ID (không kèm version), dùng để cấp quyền theo từng secret
output "secret_ids" {
  value = merge(
    { (azurerm_key_vault_secret.admin_password.name) = azurerm_key_vault_secret.admin_password.resource_versionless_id },
    { for k in var.app_roles : "pg-${k}-password" => azurerm_key_vault_secret.app_password[k].resource_versionless_id },
  )
}
