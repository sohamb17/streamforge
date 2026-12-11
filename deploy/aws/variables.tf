variable "region" {
  description = "AWS region. us-east-2 (Ohio) is close to Champaign and has 3+ AZs."
  type        = string
  default     = "us-east-2"
}

variable "admin_cidr" {
  description = "Your public IP as a /32 (curl -s https://checkip.amazonaws.com). Only this address can SSH in or open the dashboard."
  type        = string
}

variable "ssh_public_key" {
  description = "Contents of your SSH public key, e.g. file(\"~/.ssh/id_ed25519.pub\")."
  type        = string
}

variable "budget_email" {
  description = "Where AWS Budgets sends the spend alerts."
  type        = string
}

variable "monthly_budget_usd" {
  description = "Alert at 50% and 90% of this, and when the forecast exceeds it."
  type        = number
  default     = 20
}

variable "git_ref" {
  description = "Branch, tag or commit of github.com/sohamb17/streamforge to build on the instances."
  type        = string
  default     = "main"
}

variable "store_instance_type" {
  description = "One Raft node per instance. Graviton (arm64) for price."
  type        = string
  default     = "t4g.small"
}

variable "services_instance_type" {
  description = "Kafka, Postgres, Redis, stream workers, FeatureService, Prometheus and Grafana."
  type        = string
  default     = "t4g.large"
}

variable "store_fsync" {
  description = "fsync the WAL before acknowledging. Keep true for any number you publish."
  type        = bool
  default     = true
}
