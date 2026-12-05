variable "name"     { type = string } # chỉ chữ+số, duy nhất toàn cục
variable "location" { type = string }
variable "rg_name"  { type = string }
variable "sku"      { type = string }
variable "tags"     { type = map(string) }
