variable "name"             { type = string }
variable "location"         { type = string }
variable "rg_name"          { type = string }
variable "tenant_id"        { type = string }
variable "pe_subnet_id"     { type = string }
variable "dns_zone_id"      { type = string }
variable "purge_protection" { type = bool }
variable "allowed_ips" {
  description = "IP egress của CI runner để Terraform ghi secret (data plane)"
  type        = list(string)
  default     = []
}
variable "private_endpoint" {
  type = bool
  default = true
}
variable "restrict_network" {
  type = bool
  default = true
}
variable "tags" { type = map(string) }
