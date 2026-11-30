"""Dimension de comercios SCD tipo 2 a partir de los snapshots semanales del CRM (R3.1).

Por que no genera versiones falsas (HALLAZGOS R2-R4):
- Cada snapshot se compara con el anterior del mismo comercio usando un hash de las columnas de negocio
  NORMALIZADAS (mayusculas, sin tildes ni puntuacion, alias de ciudad, NIT sin digito de verificacion).
  Los cambios de formato que traen los snapshots (~1.000 comercios por semana) no cambian el hash.
- Una version nueva nace solo cuando el hash cambia respecto al snapshot anterior. Snapshots identicos
  (o duplicados dentro del mismo snapshot) no crean versiones.

Columnas que participan en la deteccion de cambios (COLUMNAS_SCD2): nombre_comercial, documento_tributario,
segmento, ciudad, region, estado, plan_comision. fecha_afiliacion es inmutable (tipo 1: se toma la ultima).

Vigencia:
- Primera version: desde 1900-01-01 (el primer estado conocido se asume para todo lo anterior; asi una
  transaccion anterior al primer snapshot, o de un comercio afiliado entre snapshots, tiene version).
- Versiones siguientes: desde actualizado_en si cae entre el snapshot anterior y el actual (en los datos
  ocurre en el 100 % de los cambios reales); si no, desde la fecha del snapshot.
- vigente_hasta (exclusivo) = vigente_desde de la version siguiente; la actual tiene 9999-12-31 y es_actual.

La dimension se reconstruye completa en cada corrida desde silver.comercios_snapshot (pequena y
determinista: misma entrada -> mismas versiones, lo que la hace idempotente y igual en incremental y total).
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from pulso.normalizar import texto_clave

COLUMNAS_SCD2 = ["nombre_comercial", "documento_tributario", "segmento", "ciudad", "region", "estado",
                 "plan_comision"]
INICIO = "1900-01-01 00:00:00"
FIN = "9999-12-31 00:00:00"


def hash_negocio(columnas=COLUMNAS_SCD2):
    return F.sha2(F.concat_ws("||", *[F.coalesce(texto_clave(F.col(c)), F.lit("<nulo>")) for c in columnas]), 256)


def versiones(snaps: DataFrame) -> DataFrame:
    """Una fila por version de comercio. `snaps` = silver.comercios_snapshot."""
    llave = ["pais", "comercio_id"]
    w = Window.partitionBy(*llave).orderBy("snapshot_fecha")
    s = (snaps.withColumn("_hash", hash_negocio())
              .withColumn("_hash_prev", F.lag("_hash").over(w))
              .withColumn("_snap_prev", F.lag("snapshot_fecha").over(w)))
    inicio_ts = F.to_timestamp(F.lit(INICIO))
    snap_ts = F.col("snapshot_fecha").cast("timestamp")
    desde_cambio = F.when(
        F.col("actualizado_en").isNotNull()
        & (F.col("actualizado_en") > F.col("_snap_prev").cast("timestamp"))
        & (F.col("actualizado_en") <= snap_ts + F.expr("INTERVAL 1 DAY")), F.col("actualizado_en")).otherwise(snap_ts)
    v = (s.where(F.col("_hash_prev").isNull() | (F.col("_hash") != F.col("_hash_prev")))
          .withColumn("vigente_desde", F.when(F.col("_hash_prev").isNull(), inicio_ts).otherwise(desde_cambio)))
    wv = Window.partitionBy(*llave).orderBy("vigente_desde")
    fecha_af = (snaps.withColumn("_rn", F.row_number().over(
        Window.partitionBy(*llave).orderBy(F.col("snapshot_fecha").desc())))
        .where("_rn = 1").select(*llave, "fecha_afiliacion"))
    ultimo = snaps.groupBy(*llave).agg(F.max("snapshot_fecha").alias("ultimo_snapshot"))
    return (v.withColumn("version", F.row_number().over(wv))
             .withColumn("vigente_hasta", F.coalesce(F.lead("vigente_desde").over(wv), F.to_timestamp(F.lit(FIN))))
             .drop("fecha_afiliacion")
             .join(fecha_af, llave).join(ultimo, llave)
             .select(
                 F.concat("pais", F.lit("-"), F.col("comercio_id").cast("string"), F.lit("#"),
                          F.col("version").cast("string")).alias("comercio_sk"),
                 F.concat("pais", F.lit("-"), F.col("comercio_id").cast("string")).alias("comercio_key"),
                 "pais", "comercio_id", "version", *COLUMNAS_SCD2, "fecha_afiliacion",
                 "vigente_desde", "vigente_hasta",
                 (F.col("vigente_hasta") == F.to_timestamp(F.lit(FIN))).alias("es_actual"),
                 F.col("snapshot_fecha").alias("snapshot_origen"), "ultimo_snapshot",
                 F.col("_hash").alias("hash_atributos"),
                 F.lit(False).alias("es_inferido")))


def inferidos(transacciones: DataFrame, dim: DataFrame) -> DataFrame:
    """Comercios con transacciones y sin ningun snapshot: una version 'NO IDENTIFICADO' de vigencia total.
    Cuando lleguen al CRM, la siguiente corrida reconstruye la dimension y el miembro se reemplaza."""
    faltan = (transacciones.select("pais", "comercio_id").distinct()
              .join(dim.select("pais", "comercio_id"), ["pais", "comercio_id"], "left_anti"))
    key = F.concat("pais", F.lit("-"), F.col("comercio_id").cast("string"))
    return faltan.select(
        F.concat(key, F.lit("#1")).alias("comercio_sk"), key.alias("comercio_key"), "pais", "comercio_id",
        F.lit(1).alias("version"), F.lit("NO IDENTIFICADO EN CRM").alias("nombre_comercial"),
        F.to_timestamp(F.lit(INICIO)).alias("vigente_desde"), F.to_timestamp(F.lit(FIN)).alias("vigente_hasta"),
        F.lit(True).alias("es_actual"), F.lit(True).alias("es_inferido"))


def dimension(snaps: DataFrame, transacciones: DataFrame) -> DataFrame:
    v = versiones(snaps)
    return v.unionByName(inferidos(transacciones, v), allowMissingColumns=True)


def resumen(dim: DataFrame) -> DataFrame:
    """resultados/scd2_resumen.csv: comercios, comercios_con_cambios, versiones_totales (sin inferidos)."""
    d = dim.where(~F.col("es_inferido"))
    por = d.groupBy("comercio_key").agg(F.count("*").alias("n"))
    return por.agg(F.count("*").alias("comercios"),
                   F.sum(F.when(F.col("n") > 1, 1).otherwise(0)).alias("comercios_con_cambios"),
                   F.sum("n").alias("versiones_totales"))


def versiones_ingenuas(bronze_crm: DataFrame) -> int:
    """Diagnostico: cuantas versiones saldrian comparando los valores CRUDOS del CRM (sin normalizar).
    Sirve para cuantificar las versiones falsas que evita la normalizacion."""
    crudas = ["nombre_comercial", "documento_tributario", "segmento", "ciudad", "region", "estado", "plan_comision"]
    h = F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c), F.lit("<nulo>")) for c in crudas]), 256)
    s = (bronze_crm.select(F.col("pais"), F.trim("comercio_id").alias("comercio_id"), "_fecha_carga", h.alias("_h"))
         .dropDuplicates(["pais", "comercio_id", "_fecha_carga"]))
    w = Window.partitionBy("pais", "comercio_id").orderBy("_fecha_carga")
    return (s.withColumn("_p", F.lag("_h").over(w))
             .where(F.col("_p").isNull() | (F.col("_p") != F.col("_h"))).count())
