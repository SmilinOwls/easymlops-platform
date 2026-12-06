terraform {
  required_version = ">= 1.9"
  required_providers {
    azurerm = { source = "hashicorp/azurerm", version = "~> 4.40" }
    random  = { source = "hashicorp/random", version = "~> 3.6" }
  }
  # terraform init -backend-config=envs/<env>.backend.hcl
  backend "azurerm" {}
}

provider "azurerm" {
  features {}
  use_oidc            = true
  storage_use_azuread = true
}
