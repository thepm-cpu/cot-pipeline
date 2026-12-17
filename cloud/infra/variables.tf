variable "project" {
  description = "Short name used for every resource. Deploys find the server by this tag."
  type        = string
  default     = "cotpipe"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,20}$", var.project))
    error_message = "Use 2 to 21 lowercase letters, digits or dashes, starting with a letter."
  }
}

variable "region" {
  description = "AWS region for everything."
  type        = string
  default     = "eu-central-1"
}

variable "github_repo" {
  description = "The GitHub repository allowed to deploy, as owner/name, with the exact case GitHub shows."
  type        = string

  validation {
    condition     = can(regex("^[A-Za-z0-9-]+/[A-Za-z0-9._-]+$", var.github_repo))
    error_message = "Write it as owner/name, for example owner/cot-pipeline."
  }
}

variable "instance_type" {
  description = "Server size. t4g.micro (Arm, 2 vCPU, 1 GiB) is enough with the swap file."
  type        = string
  default     = "t4g.micro"
}

variable "root_volume_gb" {
  description = "Disk size in GB. Data and Docker images both live here."
  type        = number
  default     = 12

  validation {
    condition     = var.root_volume_gb >= 8
    error_message = "Amazon Linux 2023 needs at least 8 GB."
  }
}

variable "swap_mb" {
  description = "Swap file size in MB, so a big pandas job doesn't run out of memory."
  type        = number
  default     = 1024
}

variable "compose_version" {
  description = "Docker Compose plugin release to install, like v2.39.4, or latest."
  type        = string
  default     = "latest"
}

variable "vpc_cidr" {
  description = "Address range for the private network."
  type        = string
  default     = "10.42.0.0/16"
}

variable "alert_email" {
  description = "Email for budget alerts. Leave empty to skip the budget."
  type        = string
  default     = ""
}

variable "monthly_budget_usd" {
  description = "Send an email when the whole AWS bill heads past this many US dollars a month."
  type        = number
  default     = 15
}

variable "create_github_oidc_provider" {
  description = "Set to false if this AWS account already has GitHub's OIDC provider."
  type        = bool
  default     = true
}
