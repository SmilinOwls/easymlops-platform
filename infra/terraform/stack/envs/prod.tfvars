env                        = "prod"
location                   = "southeastasia"
vnet_cidr                  = "10.20.0.0/16"
admin_group_ids            = [] # TODO
kv_allowed_ips             = [] # TODO
acr_sku                    = "Premium"
storage_replication        = "ZRS"
key_vault_purge_protection = true

system_pool = { vm_size = "Standard_D4ds_v5", min = 3, max = 5, zones = ["1", "2", "3"] }

pools = {
  apps = { vm_size = "Standard_D4ds_v5", min = 3, max = 8, zones = ["1", "2", "3"], spot = false,
  labels = { pool = "apps" }, taints = [] }
  data = { vm_size = "Standard_E8ds_v5", min = 3, max = 6, zones = ["1", "2", "3"], spot = false,
  labels = { pool = "data" }, taints = ["workload=data:NoSchedule"] }
  ml = { vm_size = "Standard_D16ds_v5", min = 0, max = 8, zones = ["1", "2", "3"], spot = true,
  labels = { pool = "ml" }, taints = ["workload=ml:NoSchedule"] }
}

postgres = { sku_name = "GP_Standard_D4ds_v5", storage_mb = 524288, ha = true, backup_days = 14, geo_backup = true }
redis    = { sku_name = "Balanced_B5", ha = true }
