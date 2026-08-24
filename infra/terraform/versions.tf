terraform {
  required_version = ">= 1.7.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.80"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.6"
    }
    archive = {
      source  = "hashicorp/archive"
      version = "~> 2.6"
    }
  }
}

provider "aws" {
  # Named profiles are picked up from AWS_PROFILE / ~/.aws automatically.
  # Do not set `profile` here: it breaks Docker applies that use exported
  # AWS_ACCESS_KEY_ID credentials without a mounted ~/.aws directory.
  region = var.aws_region
}

data "aws_caller_identity" "current" {}

data "aws_vpc" "default" {
  count   = var.enable_rds ? 1 : 0
  default = true
}

data "aws_subnets" "default" {
  count = var.enable_rds ? 1 : 0
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default[0].id]
  }
}

data "aws_subnet" "default" {
  for_each = var.enable_rds ? toset(data.aws_subnets.default[0].ids) : toset([])
  id       = each.value
}

locals {
  name        = var.project_name
  account_id  = data.aws_caller_identity.current.account_id
  bucket_name = coalesce(var.raw_bucket_name, "${var.project_name}-raw-${data.aws_caller_identity.current.account_id}")
  private_subnet_ids = [
    for id, subnet in data.aws_subnet.default : id
    if subnet.map_public_ip_on_launch == false
  ]
  subnet_ids = (
    var.enable_rds
    ? (length(local.private_subnet_ids) >= 2 ? local.private_subnet_ids : data.aws_subnets.default[0].ids)
    : []
  )
}
