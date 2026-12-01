variable "databricks_account_id" {
  description = "ID de la cuenta de Databricks (account console, menu del usuario arriba a la derecha)."
  type        = string
}

variable "perfil_cuenta" {
  description = "Perfil de la CLI de Databricks autenticado contra https://accounts.cloud.databricks.com."
  type        = string
  default     = "pulso-cuenta"
}

variable "nombre_workspace" {
  type    = string
  default = "pulso-puntored"
}

variable "region" {
  type    = string
  default = "us-east-1"
}
