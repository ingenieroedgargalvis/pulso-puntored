output "workspace_id" {
  value = databricks_mws_workspaces.pulso.workspace_id
}

output "workspace_url" {
  description = "Usar como host del perfil de workspace y como variable workspace_url de 02_datos."
  value       = databricks_mws_workspaces.pulso.workspace_url
}
