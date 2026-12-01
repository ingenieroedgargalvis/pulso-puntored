# Infraestructura Databricks sobre AWS (Terraform)

Dos módulos separados, como recomienda el proveedor de Databricks (el que crea el workspace usa el
proveedor de **cuenta**; el que lo configura usa el proveedor de **workspace**):

| Módulo | Crea | Proveedor |
|---|---|---|
| `01_workspace` | Workspace **serverless** `pulso-puntored` en us-east-1 | Databricks (cuenta) |
| `02_datos` | Bucket S3 privado, rol IAM + política, storage credential, external location, catálogos `pulso_bronze/silver/gold/control` (esquema `pulso` en cada uno), volumen externo `pulso_bronze.pulso.landing` y volúmenes `pulso_gold.pulso.resultados` y `pulso_control.pulso.artefactos` (wheel del bundle) | AWS + Databricks (workspace) |

Nombres del desarrollo paralelo (no se tocan y no chocan): bucket `puntored-pulso-edgar`, rol
`rol-databricks-pulso`, catálogo `pulso` con esquema `bronze` y volumen `pulso.bronze.landing`.

Disposición del bucket `pulso-v2-lakehouse-<cuenta_aws>`:
```
landing/ola_1/landing/...   volumen externo /Volumes/pulso_bronze/pulso/landing (copia de dataset_pulso_ESENCIAL-2026)
landing/ola_2/landing/...
uc/bronze|silver|gold|control/   almacenamiento administrado de cada catálogo (Unity Catalog)
```

## Aislamiento frente al desarrollo paralelo
- Unity Catalog tiene **un metastore por región y cuenta**: el workspace nuevo comparte el metastore de
  us-east-1 con el anterior. Por eso la credencial, la external location y los catálogos se crean en
  modo `ISOLATED` (solo el workspace nuevo los ve) y con nombres propios: los nombres de catálogo y de
  credencial son únicos en todo el metastore.
- El rol `rol-databricks-pulso` y el bucket anterior no se tocan; el rol nuevo es `rol-databricks-pulso-v2`.

## Costos
Serverless: no hay VPC ni NAT gateway en AWS; el cómputo se cobra en DBU (créditos de Databricks).
En AWS solo queda el almacenamiento S3 (MB) y las peticiones.

## Ejecución
Requisitos: Terraform >= 1.5, AWS CLI y Databricks CLI autenticados.

```powershell
# 0. Autenticación a nivel de CUENTA (abre el navegador)
databricks auth login --host https://accounts.cloud.databricks.com --account-id <ACCOUNT_ID> --profile pulso-cuenta

# 1. Workspace
cd infra\terraform\01_workspace
copy terraform.tfvars.example terraform.tfvars   # completar databricks_account_id
terraform init
terraform plan -out plan.tfplan
terraform apply plan.tfplan
terraform output workspace_url

# 2. Autenticación contra el workspace NUEVO
databricks auth login --host <workspace_url> --profile pulso-ws

# 3. Datos y conexión
cd ..\02_datos
copy terraform.tfvars.example terraform.tfvars   # completar workspace_url
terraform init
terraform plan -out plan.tfplan
terraform apply plan.tfplan

# 4. Subir la landing (desde la raíz del proyecto)
terraform output -raw comando_subir_landing
```

El estado (`terraform.tfstate`) queda local en cada carpeta y está en `.gitignore`.
Para destruir: `terraform destroy` en `02_datos` y luego en `01_workspace` (los catálogos no se
borran si tienen tablas: `force_destroy = false` a propósito).
