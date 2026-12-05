output "client_ids" { value = { for k, i in azurerm_user_assigned_identity.this : k => i.client_id } }
