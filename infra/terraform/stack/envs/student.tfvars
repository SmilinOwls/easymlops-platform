# Profile Azure for Students: 1 cụm nhỏ, chạy tiết kiệm. Chạy Terraform cục bộ bằng `az login`.
env                        = "student"
location                   = "eastasia"
vnet_cidr                  = "10.30.0.0/16"
acr_sku                    = "Basic"
storage_replication        = "LRS"
key_vault_purge_protection = false

# Tenant của sinh viên thường là tenant của trường: không tạo được nhóm Entra / app registration
enable_aad_rbac         = false
private_networking      = false # không dùng private endpoint (mỗi cái ~7 USD/tháng)
private_cluster         = false
api_authorized_ips      = ["14.243.253.197/32"] # TODO: ["<IP công cộng của bạn>/32"]
azure_policy            = false
aks_sku_tier            = "Free"
upgrade_channel         = "none" # không để surge node vượt quota vCPU
node_os_upgrade_channel = "None"

# Không chia zone: tránh lỗi quota/policy của subscription sinh viên
system_pool          = { vm_size = "Standard_B2as_v2", min = 1, max = 1, zones = [] }
system_critical_only = false # system pool cũng chạy operators/ingress
system_labels        = { pool = "apps" }

pools = {
  data = { vm_size = "Standard_B2as_v2", min = 1, max = 1, zones = [], spot = false,
  labels = { pool = "data" }, taints = ["workload=data:NoSchedule"] }
}

# Burstable, không HA. Nếu báo "location not available", thử southeastasia hoặc chạy Postgres trong cluster.
postgres = { sku_name = "GP_Standard_D2ds_v5", storage_mb = 32768, ha = false, backup_days = 7, geo_backup = false }
# Bỏ Azure Managed Redis (đắt): sẽ chạy Redis nhỏ trong cluster ở giai đoạn Feast
redis = { sku_name = "Balanced_B0", ha = false, enabled = false }