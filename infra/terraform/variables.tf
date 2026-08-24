variable "aws_region" {
  type    = string
  default = "ap-southeast-2"
}

variable "aws_profile" {
  type        = string
  default     = ""
  description = "Unused by the provider (kept for CLI docs). Set AWS_PROFILE in the environment instead."
}

variable "project_name" {
  type    = string
  default = "specimenflow"
}

variable "raw_bucket_name" {
  type    = string
  default = ""
}

variable "allowed_cidr" {
  type        = string
  default     = "202.80.150.67/32"
  description = "CIDR allowed to reach RDS (developer workstation)."
}

variable "enable_rds" {
  type    = bool
  default = false
}

variable "db_instance_class" {
  type    = string
  default = "db.t4g.micro"
}
