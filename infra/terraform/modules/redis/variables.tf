variable "name"         { type = string }
variable "location"     { type = string }
variable "rg_name"      { type = string }
variable "sku_name"     { type = string } # ví dụ Balanced_B5
variable "ha_enabled"   { type = bool }
variable "pe_subnet_id" { type = string }
variable "dns_zone_id"  { type = string }
variable "key_vault_id" { type = string }
variable "enabled" {
  type = bool
  default = true
}
variable "tags"         { type = map(string) }
variable "depends_on_kv_role" {
  type    = string
  default = ""
}
