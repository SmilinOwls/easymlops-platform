env                        = "test"
location                   = "southeastasia"
vnet_cidr                  = "10.10.0.0/16"
admin_group_ids            = [] # TODO: object id của nhóm Entra admin cluster
kv_allowed_ips             = [] # TODO: IP egress của CI runner
acr_sku                    = "Standard"
storage_replication        = "LRS"
key_vault_purge_protection = false

system_pool = { vm_size = "Standard_D4ds_v5", min = 2, max = 3, zones = ["1", "2", "3"] }

pools = {
  apps = { vm_size = "Standard_D4ds_v5", min = 1, max = 3, zones = ["1", "2", "3"], spot = false,
  labels = { pool = "apps" }, taints = [] }
  data = { vm_size = "Standard_E4ds_v5", min = 1, max = 3, zones = ["1", "2", "3"], spot = false,
  labels = { pool = "data" }, taints = ["workload=data:NoSchedule"] }
  ml = { vm_size = "Standard_D8ds_v5", min = 0, max = 3, zones = ["1", "2", "3"], spot = true,
  labels = { pool = "ml" }, taints = ["workload=ml:NoSchedule"] }
}

postgres = { sku_name = "GP_Standard_D2ds_v5", storage_mb = 131072, ha = false, backup_days = 7, geo_backup = false }
redis    = { sku_name = "Balanced_B1", ha = false }
