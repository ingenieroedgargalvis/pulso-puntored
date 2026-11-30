"""Silver del CRM: snapshots semanales normalizados y deduplicados.

La normalizacion separa ruido de formato de cambios reales (HALLAZGOS R2): sin ella el SCD2 crearia
~1.000 versiones falsas por semana. Columnas de negocio normalizadas:
- ciudad: texto_clave + diccionario de alias -> nombre canonico (o el texto original con initcap).
- documento_tributario: CO -> NIT base de 9 digitos (sin digito de verificacion); MX -> RFC alfanumerico.
- fecha_afiliacion: tres formatos -> date.
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from pulso.config import Config
from pulso.normalizar import fecha_multiformato, homologar, texto_clave, texto_limpio


def snapshots(bronze: DataFrame, cfg: Config) -> DataFrame:
    ciudad_clave = texto_clave(F.col("ciudad"))
    ciudad = F.coalesce(homologar(ciudad_clave, cfg.homologaciones["ciudades"]), F.initcap(F.lower(ciudad_clave)))
    doc = F.upper(F.regexp_replace(F.col("documento_tributario"), r"[^0-9A-Za-z]", ""))
    pais = F.upper(F.trim("pais"))
    df = bronze.select(
        F.trim("comercio_id").cast("bigint").alias("comercio_id"),
        pais.alias("pais"),
        texto_limpio(F.col("nombre_comercial")).alias("nombre_comercial"),
        F.when(pais == "CO", F.substring(doc, 1, 9)).otherwise(doc).alias("documento_tributario"),
        texto_limpio(F.col("segmento")).alias("segmento"),
        ciudad.alias("ciudad"),
        texto_limpio(F.col("region")).alias("region"),
        F.upper(F.trim("estado")).alias("estado"),
        F.upper(F.trim("plan_comision")).alias("plan_comision"),
        fecha_multiformato(F.col("fecha_afiliacion")).alias("fecha_afiliacion"),
        F.to_timestamp(F.trim("actualizado_en"), "yyyy-MM-dd HH:mm:ss").alias("actualizado_en"),
        F.to_date("_fecha_carga").alias("snapshot_fecha"),
        "_archivo", "_ola",
    )
    # Duplicados dentro de un snapshot: se conserva la fila con actualizado_en mas reciente
    # (en los datos actuales todos son identicos).
    # Llave del comercio: (pais, comercio_id). Hoy los rangos no se cruzan, pero nada lo garantiza.
    w = Window.partitionBy("pais", "comercio_id", "snapshot_fecha").orderBy(F.col("actualizado_en").desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def actuales(snaps: DataFrame) -> DataFrame:
    """Atributos del comercio en su ultimo snapshot + primera/ultima vez visto.
    (El historico SCD2 es gold.dim_comercio.)"""
    w = Window.partitionBy("pais", "comercio_id").orderBy(F.col("snapshot_fecha").desc())
    rango = snaps.groupBy("pais", "comercio_id").agg(F.min("snapshot_fecha").alias("primer_snapshot"),
                                                     F.max("snapshot_fecha").alias("ultimo_snapshot"))
    return (snaps.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn", "_archivo")
            .join(rango, ["pais", "comercio_id"]))
