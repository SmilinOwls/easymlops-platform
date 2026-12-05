output "hostname" { value = try(azurerm_managed_redis.this[0].hostname, null) }
