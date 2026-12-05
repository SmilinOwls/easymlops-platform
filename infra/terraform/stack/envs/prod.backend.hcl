subscription_id     = ""
resource_group_name  = "rg-tfstate"
storage_account_name = "sttfstateeasymlops" # TODO: tạo trước, bật versioning + soft delete
container_name       = "tfstate"
key                  = "easymlops-prod.tfstate"
use_oidc             = true
use_azuread_auth     = true
