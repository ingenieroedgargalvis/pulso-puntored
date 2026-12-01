variable "workspace_url" {
  description = "Salida workspace_url de 01_workspace (https://....cloud.databricks.com)."
  type        = string
}

variable "perfil_workspace" {
  description = "Perfil de la CLI de Databricks autenticado contra el workspace nuevo."
  type        = string
  default     = "pulso-ws"
}

variable "perfil_aws" {
  description = "Perfil de la CLI de AWS (null = credenciales por defecto)."
  type        = string
  default     = null
}

variable "region" {
  type    = string
  default = "us-east-1"
}

variable "prefijo" {
  description = "Prefijo de recursos AWS y de Unity Catalog (minusculas y guiones). Distinto al del desarrollo paralelo."
  type        = string
  default     = "pulso-v2"
}

variable "prefijo_catalogo" {
  description = "Prefijo de catalogos (letras, numeros y _). Los nombres de catalogo son unicos en todo el metastore."
  type        = string
  default     = "pulso"
}
