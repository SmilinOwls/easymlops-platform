variable "subscription_id" { type = string }
variable "env"             { type = string }
variable "location"        { type = string }
variable "vnet_cidr"       { type = string }
variable "admin_group_ids" {
  type    = list(string)
  default = []
}
variable "kv_allowed_ips" {
  type    = list(string)
  default = []
}
variable "acr_sku"         { type = string }
variable "kubernetes_version" {
  type    = string
  default = null
}
variable "system_pool" {
  type = object({ vm_size = string, min = number, max = number, zones = list(string) })
}
variable "pools" {
  type = map(object({
    vm_size = string, min = number, max = number, zones = list(string),
    spot = bool, labels = map(string), taints = list(string)
  }))
}
variable "postgres" {
  type = object({
    sku_name = string, storage_mb = number, ha = bool,
    backup_days = number, geo_backup = bool
  })
}
variable "redis" {
  type = object({ sku_name = string, ha = bool, enabled = optional(bool, true) })
}
# --- tuỳ chọn cho profile student (mặc định = hành vi production) ---
variable "private_networking" {
  type = bool
  default = true
}
variable "private_cluster" {
  type = bool
  default = true
}
variable "api_authorized_ips" {
  type    = list(string)
  default = []
}
variable "enable_aad_rbac" {
  type = bool
  default = true
}
variable "azure_policy" {
  type = bool
  default = true
}
variable "aks_sku_tier" {
  type = string
  default = "Standard"
}
variable "system_critical_only" {
  type = bool
  default = true
}
variable "system_labels" {
  type    = map(string)
  default = {}
}
variable "upgrade_channel" {
  type = string
  default = "patch"
}
variable "node_os_upgrade_channel" {
  type = string
  default = "NodeImage"
}
variable "storage_replication" { type = string }
variable "key_vault_purge_protection" { type = bool }
