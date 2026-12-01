# Paso 2: bucket S3 nuevo + conexion Unity Catalog (storage credential y external location) +
# catalogos, esquemas y volumen del proyecto, todo dentro del workspace creado en 01_workspace.
#
# Aislamiento frente al desarrollo paralelo: el metastore de us-east-1 es compartido, asi que la
# credencial, la external location y los catalogos se crean en modo ISOLATED: solo el workspace nuevo
# puede usarlos. El rol IAM y el bucket tambien son nuevos; `rol-databricks-pulso` no se toca.

terraform {
  required_version = ">= 1.5"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 5.0"
    }
    databricks = {
      source  = "databricks/databricks"
      version = ">= 1.85.0"
    }
    time = {
      source  = "hashicorp/time"
      version = ">= 0.9"
    }
  }
}

provider "aws" {
  region  = var.region
  profile = var.perfil_aws
  default_tags {
    tags = { proyecto = "pulso", gestionado_por = "terraform" }
  }
}

provider "databricks" {
  host    = var.workspace_url
  profile = var.perfil_workspace # perfil de ~/.databrickscfg autenticado contra el workspace NUEVO
}

data "aws_caller_identity" "actual" {}

locals {
  cuenta_aws = data.aws_caller_identity.actual.account_id
  bucket     = "${var.prefijo}-lakehouse-${local.cuenta_aws}" # nombre global unico
  rol        = "rol-databricks-${var.prefijo}"
  rol_arn    = "arn:aws:iam::${local.cuenta_aws}:role/${local.rol}"
  capas      = ["bronze", "silver", "gold", "control"]
}

# ---------------------------------------------------------------- S3
resource "aws_s3_bucket" "lake" {
  bucket = local.bucket
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# ---------------------------------------------------------------- Unity Catalog <-> IAM
# El rol debe confiar en el rol maestro de Unity Catalog con el external_id de la credencial, y la
# credencial necesita el ARN del rol: se crea la credencial primero (con el ARN calculado y sin validar),
# luego el rol con su external_id, y se espera la propagacion de IAM antes de la external location.
resource "databricks_storage_credential" "lake" {
  name            = "${var.prefijo}-credencial"
  comment         = "Proyecto Pulso - acceso al bucket ${local.bucket}"
  isolation_mode  = "ISOLATION_MODE_ISOLATED"
  skip_validation = true
  aws_iam_role {
    role_arn = local.rol_arn
  }
}

data "databricks_aws_unity_catalog_assume_role_policy" "lake" {
  aws_account_id = local.cuenta_aws
  role_name      = local.rol
  external_id    = databricks_storage_credential.lake.aws_iam_role[0].external_id
}

data "databricks_aws_unity_catalog_policy" "lake" {
  aws_account_id = local.cuenta_aws
  bucket_name    = aws_s3_bucket.lake.id
  role_name      = local.rol
}

resource "aws_iam_policy" "lake" {
  name   = "politica-databricks-${var.prefijo}"
  policy = data.databricks_aws_unity_catalog_policy.lake.json
}

resource "aws_iam_role" "lake" {
  name               = local.rol
  assume_role_policy = data.databricks_aws_unity_catalog_assume_role_policy.lake.json
}

resource "aws_iam_role_policy_attachment" "lake" {
  role       = aws_iam_role.lake.name
  policy_arn = aws_iam_policy.lake.arn
}

resource "time_sleep" "propagacion_iam" {
  depends_on      = [aws_iam_role_policy_attachment.lake]
  create_duration = "30s"
}

resource "databricks_external_location" "lake" {
  name            = "${var.prefijo}-lake"
  url             = "s3://${aws_s3_bucket.lake.id}/"
  credential_name = databricks_storage_credential.lake.name
  isolation_mode  = "ISOLATION_MODE_ISOLATED"
  comment         = "Landing (landing/) y almacenamiento administrado de los catalogos (uc/)"
  depends_on      = [time_sleep.propagacion_iam]
}

# ---------------------------------------------------------------- Catalogos (uno por capa)
resource "databricks_catalog" "capa" {
  for_each       = toset(local.capas)
  name           = "${var.prefijo_catalogo}_${each.key}"
  storage_root   = "s3://${aws_s3_bucket.lake.id}/uc/${each.key}"
  isolation_mode = "ISOLATED"
  comment        = "Proyecto Pulso - capa ${each.key}"
  force_destroy  = false
  depends_on     = [databricks_external_location.lake]
}

resource "databricks_schema" "pulso" {
  for_each     = databricks_catalog.capa
  catalog_name = each.value.name
  name         = "pulso"
}

# Landing como volumen EXTERNO sobre s3://<bucket>/landing/. En computo serverless (Spark Connect) no
# hay sparkContext ni acceso a la JVM, asi que los archivos se listan con las API de archivos de Python
# sobre /Volumes/...; ademas el volumen permite subir archivos desde la interfaz.
resource "databricks_volume" "landing" {
  catalog_name     = databricks_catalog.capa["bronze"].name
  schema_name      = databricks_schema.pulso["bronze"].name
  name             = "landing"
  volume_type      = "EXTERNAL"
  storage_location = "s3://${aws_s3_bucket.lake.id}/landing"
  comment          = "Landing de las olas (equivalente de dataset_pulso_ESENCIAL-2026 local)"
}

# Artefactos del bundle (wheel del paquete pulso). Ver databricks.yml (artifact_path).
resource "databricks_volume" "artefactos" {
  catalog_name = databricks_catalog.capa["control"].name
  schema_name  = databricks_schema.pulso["control"].name
  name         = "artefactos"
  volume_type  = "MANAGED"
  comment      = "Wheels desplegados por databricks bundle deploy"
}

resource "databricks_volume" "resultados" {
  catalog_name = databricks_catalog.capa["gold"].name
  schema_name  = databricks_schema.pulso["gold"].name
  name         = "resultados"
  volume_type  = "MANAGED"
  comment      = "CSV exportados por pulso.exportar (equivalente de resultados/ local)"
}
