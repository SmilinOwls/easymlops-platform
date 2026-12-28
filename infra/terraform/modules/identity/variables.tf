variable "name" { type = string }
variable "location" { type = string }
variable "rg_name" { type = string }
variable "oidc_issuer_url" { type = string }
variable "storage_account_id" { type = string }
variable "secret_ids" {
  description = "Tên secret Key Vault -> resource ID không kèm version"
  type        = map(string)
}
variable "workloads" {
  description = "Mỗi workload = 1 UAMI gắn với 1 ServiceAccount"
  type = map(object({
    namespace       = string
    service_account = string
    storage         = bool         # cần Storage Blob Data Contributor
    secrets         = list(string) # secret Key Vault được phép đọc
  }))
}
variable "tags" { type = map(string) }
