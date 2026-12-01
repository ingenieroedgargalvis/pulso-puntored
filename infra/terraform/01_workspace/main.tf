# Paso 1: workspace serverless nuevo en la cuenta de Databricks (proveedor a nivel de CUENTA).
#
# Serverless: Databricks pone el computo y el almacenamiento por defecto del workspace, asi que no se
# crean VPC, NAT gateway, rol cross-account ni bucket raiz en AWS. Es el mismo tipo de workspace que el
# desarrollo paralelo. Los datos del proyecto viven en un bucket propio que se conecta en 02_datos.
#
# El workspace queda asignado automaticamente al metastore de Unity Catalog de us-east-1 (hay uno por
# region y por cuenta, compartido con el workspace anterior). Ver README.md de esta carpeta.

terraform {
  required_version = ">= 1.5"
  required_providers {
    databricks = {
      source  = "databricks/databricks"
      version = ">= 1.85.0"
    }
  }
}

provider "databricks" {
  host       = "https://accounts.cloud.databricks.com"
  account_id = var.databricks_account_id
  profile    = var.perfil_cuenta # perfil de ~/.databrickscfg creado con `databricks auth login` a nivel de cuenta
}

resource "databricks_mws_workspaces" "pulso" {
  account_id     = var.databricks_account_id
  workspace_name = var.nombre_workspace
  aws_region     = var.region
  compute_mode   = "SERVERLESS"
}
