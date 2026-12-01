output "bucket" {
  value = aws_s3_bucket.lake.id
}

output "rol_iam" {
  value = aws_iam_role.lake.arn
}

output "comando_subir_landing" {
  description = "Ejecutar desde la raiz del proyecto para subir las olas a la landing."
  value       = "aws s3 sync dataset_pulso_ESENCIAL-2026 s3://${aws_s3_bucket.lake.id}/landing --exclude \"*\" --include \"ola_*/landing/*\""
}

output "conf_databricks_yaml" {
  description = "Valores para conf/databricks.yaml."
  value       = <<-EOT
    landing:
      raiz: /Volumes/${databricks_volume.landing.catalog_name}/${databricks_volume.landing.schema_name}/${databricks_volume.landing.name}
      plantilla: "{raiz}/{ola}/landing"
    esquemas:
      bronze: ${databricks_schema.pulso["bronze"].id}
      silver: ${databricks_schema.pulso["silver"].id}
      gold: ${databricks_schema.pulso["gold"].id}
      control: ${databricks_schema.pulso["control"].id}
    resultados_dir: /Volumes/${databricks_volume.resultados.catalog_name}/${databricks_volume.resultados.schema_name}/${databricks_volume.resultados.name}
  EOT
}
