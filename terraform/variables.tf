variable "subscription_id" {
  description = "Target Azure Subscription ID where resources will be deployed."
  type        = string
}

variable "project_name" {
  description = "Project name used for Azure resource naming."
  type        = string
  default     = "autonomous-chaos-sre"
}

variable "project_prefix" {
  description = "Short lowercase alphanumeric prefix for globally unique names."
  type        = string
  default     = "chaossre"

  validation {
    condition     = length(var.project_prefix) >= 4 && length(var.project_prefix) <= 12 && length(regexall("[^a-z0-9]", var.project_prefix)) == 0
    error_message = "project_prefix must be 4 to 12 lowercase alphanumeric characters only."
  }
}

variable "location" {
  description = "Primary Azure region for deployment."
  type        = string
  default     = "southeastasia"
}

variable "environment" {
  description = "Deployment environment label."
  type        = string
  default     = "prod"
}

variable "availability_zones" {
  description = "Availability zones for Multi-AZ CPU node pools. Set to null if unsupported in the target region."
  type        = list(string)
  default     = ["1", "2"]
}

variable "system_node_vm_size" {
  description = "VM size for the AKS critical system node pool."
  type        = string
  default     = "Standard_D4s_v5"
}

variable "system_min_count" {
  description = "Minimum nodes for the system pool."
  type        = number
  default     = 2
}

variable "system_max_count" {
  description = "Maximum nodes for the system pool."
  type        = number
  default     = 3
}

variable "platform_node_vm_size" {
  description = "VM size for Observability (Prometheus/Grafana/Loki) and Chaos Controller pool."
  type        = string
  default     = "Standard_D4s_v5"
}

variable "platform_min_count" {
  description = "Minimum nodes for the platform pool."
  type        = number
  default     = 2
}

variable "platform_max_count" {
  description = "Maximum nodes for the platform pool."
  type        = number
  default     = 4
}

variable "workload_node_vm_size" {
  description = "VM size for the isolated chaos-sandbox target microservices pool."
  type        = string
  default     = "Standard_D4s_v5"
}

variable "workload_min_count" {
  description = "Minimum nodes for the chaos-sandbox workload pool."
  type        = number
  default     = 2
}

variable "workload_max_count" {
  description = "Maximum nodes for the chaos-sandbox workload pool."
  type        = number
  default     = 6
}

variable "enable_gpu_pool" {
  description = "Set true to provision a dedicated GPU node pool for on-cluster local LLM RCA inference."
  type        = bool
  default     = false
}

variable "gpu_node_vm_size" {
  description = "GPU VM SKU for the on-cluster AIOps inference pool."
  type        = string
  default     = "Standard_NC4as_T4_v3"
}

variable "gpu_min_count" {
  description = "Minimum nodes for the GPU pool when enabled."
  type        = number
  default     = 1
}

variable "gpu_max_count" {
  description = "Maximum nodes for the GPU pool when enabled."
  type        = number
  default     = 2
}

variable "acr_sku" {
  description = "Azure Container Registry SKU tier."
  type        = string
  default     = "Premium"
}

variable "storage_replication_type" {
  description = "Replication type for the benchmark dataset archive storage account."
  type        = string
  default     = "LRS"
}

variable "kubernetes_version" {
  description = "Optional Kubernetes version. Leave null to use Azure default."
  type        = string
  default     = null
}

variable "owner" {
  description = "Owner tag for Azure resources."
  type        = string
  default     = "AbdullahMahiOfficial"
}