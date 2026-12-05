variable "name"         { type = string } # chữ thường+số, 3-24 ký tự
variable "location"     { type = string }
variable "rg_name"      { type = string }
variable "replication"  { type = string } # LRS | ZRS
variable "pe_subnet_id" { type = string }
variable "dns_zone_ids" { type = map(string) } # keys: blob, dfs
variable "containers" {
  type = list(string)
  default = [
    "validated-events", "invalidated-events", "model-checkpoints",
    "airflow-logs", "flink", "feast",
  ]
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
