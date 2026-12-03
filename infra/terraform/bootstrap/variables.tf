variable "region" {
  description = "AWS region for the state bucket."
  type        = string
  default     = "ap-southeast-2"

  validation {
    condition     = can(regex("^[a-z]{2}(-[a-z]+)+-[0-9]$", var.region))
    error_message = "region must look like an AWS region, such as ap-southeast-2."
  }
}

variable "project" {
  description = "Short project name, used as a prefix for every resource name."
  type        = string
  default     = "pit"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,20}$", var.project))
    error_message = "project must be 2-21 lowercase letters, digits or hyphens, starting with a letter."
  }
}

variable "github_repository" {
  description = "owner/name of the GitHub repository, recorded as a tag."
  type        = string
  default     = "dextermao92/pit-market-data"
}
