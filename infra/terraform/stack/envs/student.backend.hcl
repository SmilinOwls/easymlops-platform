# Student: dùng state local (bỏ block backend "azurerm" hoặc `terraform init -backend=false`).
# Muốn remote: tạo 1 storage account rẻ (LRS) rồi điền như test.backend.hcl.
subscription_id     = "04b90d94-4afb-4526-ade7-a6039eec7e46"
resource_group_name  = "rg-tfstate"
storage_account_name = "sttfstateeasymlops" # TODO: tạo trước, bật versioning + soft delete
container_name       = "tfstate"
key                  = "easymlops-student.tfstate"
use_oidc             = true
use_azuread_auth     = true
