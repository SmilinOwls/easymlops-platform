data "azurerm_client_config" "current" {}

resource "random_string" "suffix" {
  length  = 5
  upper   = false
  special = false
}

locals {
  name = "easymlops-${var.env}"
  # tên toàn cục: chỉ chữ+số
  compact = "easymlops${var.env}${random_string.suffix.result}"
  tags    = { project = "easymlops", env = var.env, managed_by = "terraform" }

  # ServiceAccount phải trùng với tên mà chart/operator tạo ra.
  # secrets = đúng các secret workload mount qua SecretProviderClass; quyền đọc cấp theo từng secret,
  # không cấp trên cả vault. Thêm objectName mới trong gitops thì phải thêm tên ở đây.
  workloads = {
    airflow = { namespace = "airflow", service_account = "airflow-worker", storage = true, secrets = [] }
    ray     = { namespace = "ray", service_account = "ray", storage = true, secrets = [] }
    mlflow  = { namespace = "mlflow", service_account = "mlflow", storage = true, secrets = ["mlflow-backend-uri"] }
    # Khi bật CDC: tạo secret cdc-db-password bằng Terraform rồi thêm vào local.secret_ids và danh sách này
    kafka-connect = { namespace = "kafka", service_account = "tracking-connect-connect", storage = true, secrets = [] }
    flink         = { namespace = "flink", service_account = "flink-job", storage = true, secrets = [] }
    feast         = { namespace = "feast", service_account = "feast", storage = false, secrets = [] }
    serving       = { namespace = "serving", service_account = "serving", storage = false, secrets = [] }
    # Giai đoạn 4: Job tạo role DB và các Deployment kv-sync (mount CSI để đồng bộ secret Key Vault -> K8s Secret)
    db-bootstrap = {
      namespace = "db-bootstrap", service_account = "db-bootstrap", storage = false
      secrets = [
        "pg-admin-password", "pg-airflow-password", "pg-mlflow-password",
        "pg-superset-password", "pg-dwh-password", "pg-feast-password",
      ]
    }
    kv-sync-airflow = {
      namespace = "airflow", service_account = "kv-sync", storage = false
      secrets = [
        "airflow-metadata-connection", "airflow-fernet-key",
        "airflow-webserver-secret-key", "airflow-conn-postgres-dwh",
      ]
    }
    kv-sync-feast = {
      namespace = "feast", service_account = "kv-sync", storage = false
      secrets   = ["pg-feast-password", "pg-dwh-password", "redis-incluster-password"]
    }
  }

  # Tên secret -> resource ID. Tên sai trong local.workloads sẽ làm plan lỗi thay vì thiếu quyền lúc chạy.
  secret_ids = merge(
    module.postgres.secret_ids,
    { for name, s in azurerm_key_vault_secret.composed : name => s.resource_versionless_id },
  )
}

resource "azurerm_resource_group" "this" {
  name     = "rg-${local.name}"
  location = var.location
  tags     = local.tags
}

module "network" {
  source    = "../modules/network"
  name      = local.name
  location  = var.location
  rg_name   = azurerm_resource_group.this.name
  vnet_cidr = var.vnet_cidr
  tags      = local.tags
}

module "acr" {
  source   = "../modules/acr"
  name     = local.compact
  location = var.location
  rg_name  = azurerm_resource_group.this.name
  sku      = var.acr_sku
  tags     = local.tags
}

module "keyvault" {
  source           = "../modules/keyvault"
  name             = "kv-${local.compact}"
  location         = var.location
  rg_name          = azurerm_resource_group.this.name
  tenant_id        = data.azurerm_client_config.current.tenant_id
  pe_subnet_id     = module.network.pe_subnet_id
  dns_zone_id      = module.network.private_dns_zone_ids["vault"]
  purge_protection = var.key_vault_purge_protection
  allowed_ips      = var.kv_allowed_ips
  private_endpoint = var.private_networking
  restrict_network = var.private_networking
  tags             = local.tags
}

module "storage" {
  source           = "../modules/storage"
  name             = local.compact
  location         = var.location
  rg_name          = azurerm_resource_group.this.name
  replication      = var.storage_replication
  pe_subnet_id     = module.network.pe_subnet_id
  dns_zone_ids     = module.network.private_dns_zone_ids
  private_endpoint = var.private_networking
  restrict_network = var.private_networking
  tags             = local.tags
}

module "postgres" {
  source                = "../modules/postgres"
  name                  = local.name
  location              = var.location
  rg_name               = azurerm_resource_group.this.name
  vnet_id               = module.network.vnet_id
  subnet_id             = module.network.postgres_subnet_id
  key_vault_id          = module.keyvault.id
  depends_on_kv_role    = module.keyvault.deployer_role_id
  sku_name              = var.postgres.sku_name
  storage_mb            = var.postgres.storage_mb
  ha_enabled            = var.postgres.ha
  backup_retention_days = var.postgres.backup_days
  geo_redundant_backup  = var.postgres.geo_backup
  tags                  = local.tags
}

module "redis" {
  source             = "../modules/redis"
  name               = local.name
  location           = var.location
  rg_name            = azurerm_resource_group.this.name
  sku_name           = var.redis.sku_name
  ha_enabled         = var.redis.ha
  pe_subnet_id       = module.network.pe_subnet_id
  dns_zone_id        = module.network.private_dns_zone_ids["redis"]
  key_vault_id       = module.keyvault.id
  depends_on_kv_role = module.keyvault.deployer_role_id
  enabled            = var.redis.enabled
  tags               = local.tags
}

module "aks" {
  source                  = "../modules/aks"
  name                    = local.name
  location                = var.location
  rg_name                 = azurerm_resource_group.this.name
  subnet_id               = module.network.aks_subnet_id
  acr_id                  = module.acr.id
  admin_group_ids         = var.admin_group_ids
  kubernetes_version      = var.kubernetes_version
  system_pool             = var.system_pool
  sku_tier                = var.aks_sku_tier
  private_cluster         = var.private_cluster
  api_authorized_ips      = var.api_authorized_ips
  enable_aad_rbac         = var.enable_aad_rbac
  azure_policy            = var.azure_policy
  system_critical_only    = var.system_critical_only
  system_labels           = var.system_labels
  upgrade_channel         = var.upgrade_channel
  node_os_upgrade_channel = var.node_os_upgrade_channel
  pools                   = var.pools
  tags                    = local.tags
}

module "identity" {
  source             = "../modules/identity"
  name               = local.name
  location           = var.location
  rg_name            = azurerm_resource_group.this.name
  oidc_issuer_url    = module.aks.oidc_issuer_url
  storage_account_id = module.storage.id
  secret_ids         = local.secret_ids
  workloads          = local.workloads
  tags               = local.tags
}
