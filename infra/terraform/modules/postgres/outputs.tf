output "fqdn" { value = azurerm_postgresql_flexible_server.this.fqdn }
output "admin_login" { value = azurerm_postgresql_flexible_server.this.administrator_login }
output "databases" { value = var.databases }
output "app_passwords" {
  value     = { for k, p in random_password.app : k => p.result }
  sensitive = true
}
