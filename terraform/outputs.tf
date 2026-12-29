output "resource_group_name" {
  description = "Azure Resource Group name."
  value       = azurerm_resource_group.main.name
}

output "location" {
  description = "Deployed Azure region."
  value       = azurerm_resource_group.main.location
}

output "vnet_name" {
  description = "Custom Virtual Network name."
  value       = azurerm_virtual_network.main.name
}

output "aks_cluster_name" {
  description = "Azure Kubernetes Service cluster name."
  value       = azurerm_kubernetes_cluster.main.name
}

output "acr_name" {
  description = "Azure Container Registry name."
  value       = azurerm_container_registry.main.name
}

output "acr_login_server" {
  description = "Azure Container Registry login server URL."
  value       = azurerm_container_registry.main.login_server
}

output "key_vault_name" {
  description = "Azure Key Vault name."
  value       = azurerm_key_vault.main.name
}

output "benchmark_storage_account_name" {
  description = "Storage Account name for exported benchmark datasets."
  value       = azurerm_storage_account.benchmark.name
}

output "benchmark_container_name" {
  description = "Blob container name for exported benchmark datasets."
  value       = azurerm_storage_container.datasets.name
}

output "log_analytics_workspace_id" {
  description = "Log Analytics Workspace resource ID."
  value       = azurerm_log_analytics_workspace.main.id
}

output "gpu_pool_enabled" {
  description = "Whether the dedicated GPU AI inference node pool is provisioned."
  value       = var.enable_gpu_pool
}

output "kubectl_connect_command" {
  description = "Command to configure kubectl credentials."
  value       = "az aks get-credentials --resource-group ${azurerm_resource_group.main.name} --name ${azurerm_kubernetes_cluster.main.name} --overwrite-existing"
}