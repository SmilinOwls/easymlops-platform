variable "name"            { type = string }
variable "location"        { type = string }
variable "rg_name"         { type = string }
variable "subnet_id"       { type = string }
variable "acr_id"          { type = string }
variable "admin_group_ids" { type = list(string) }
variable "kubernetes_version" {
  type    = string
  default = null
}
variable "system_pool" {
  type = object({ vm_size = string, min = number, max = number, zones = list(string) })
}
variable "pools" {
  description = "User node pools: apps (chung, không taint), data (Kafka/Flink/Spark), ml (Ray)"
  type = map(object({
    vm_size = string
    min     = number
    max     = number
    zones   = list(string)
    spot    = bool
    labels  = map(string)
    taints  = list(string)
  }))
}
variable "sku_tier" {
  type = string
  default = "Standard"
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
variable "tags" { type = map(string) }
