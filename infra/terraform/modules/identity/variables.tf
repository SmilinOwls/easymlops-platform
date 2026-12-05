variable "name"            { type = string }
variable "location"        { type = string }
variable "rg_name"         { type = string }
variable "oidc_issuer_url" { type = string }
variable "storage_account_id" { type = string }
variable "key_vault_id"    { type = string }
variable "workloads" {
  description = "Mỗi workload = 1 UAMI gắn với 1 ServiceAccount"
  type = map(object({
    namespace       = string
    service_account = string
    storage         = bool # cần Storage Blob Data Contributor
  }))
}
variable "tags" { type = map(string) }
