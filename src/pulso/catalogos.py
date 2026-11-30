"""Silver de catalogos: productos (con linea corporativa homologada), canales y taxonomia."""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from pulso.config import Config
from pulso.normalizar import homologar, texto_limpio


def taxonomia(bronze: DataFrame) -> DataFrame:
    ultima = bronze.agg(F.max("_archivo")).collect()[0][0]
    return (bronze.where(F.col("_archivo") == ultima)
            .select(texto_limpio(F.col("linea_negocio_corporativa")).alias("linea_negocio_corporativa"),
                    texto_limpio(F.col("descripcion")).alias("descripcion"))
            .dropDuplicates(["linea_negocio_corporativa"]))


def canales(bronze: DataFrame) -> DataFrame:
    ultima = bronze.agg(F.max("_archivo")).collect()[0][0]
    return (bronze.where(F.col("_archivo") == ultima)
            .select(F.upper(F.trim("pais")).alias("pais"),
                    F.upper(F.trim("codigo_origen")).alias("codigo_origen"),
                    F.upper(F.trim("canal_homologado")).alias("canal"),
                    texto_limpio(F.col("descripcion")).alias("descripcion"))
            .dropDuplicates(["pais", "codigo_origen"]))


def productos(bronze: DataFrame, tax: DataFrame, cfg: Config) -> DataFrame:
    """Version mas reciente del catalogo (supuesto D-09: la version nueva reemplaza a la anterior).
    La linea corporativa sale del diccionario de config y solo se acepta si existe en la taxonomia."""
    w = Window.partitionBy("producto_cod").orderBy(F.col("_fecha_carga").desc())
    base = bronze.withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
    lineas = cfg.homologaciones["lineas_negocio"]
    pais = F.upper(F.trim("pais"))
    linea = texto_limpio(F.col("linea_negocio"))
    homol = F.coalesce(*[F.when(pais == p, homologar(linea, d)) for p, d in lineas.items()])
    validas = [r[0] for r in tax.select("linea_negocio_corporativa").collect()]
    return base.select(
        F.trim("producto_cod").alias("producto_cod"),
        F.upper(F.trim("pais")).alias("pais"),
        F.trim("sku_origen").alias("sku_origen"),
        texto_limpio(F.col("nombre")).alias("nombre"),
        texto_limpio(F.col("linea_negocio")).alias("linea_negocio_origen"),
        F.when(homol.isin(validas), homol).alias("linea_negocio_corporativa"),
        texto_limpio(F.col("categoria")).alias("categoria"),
        F.upper(F.trim("comision.tipo")).alias("comision_tipo"),
        F.col("comision.valor").cast("decimal(18,4)").alias("comision_valor"),
        F.col("limites.monto_min").cast("decimal(18,2)").alias("monto_min"),
        F.col("limites.monto_max").cast("decimal(18,2)").alias("monto_max"),
        (F.lower(F.trim("activo")) == "true").alias("activo"),
        F.to_date("vigente_desde").alias("vigente_desde"),
        F.to_date(F.col("vigente_hasta") if "vigente_hasta" in bronze.columns
                  else F.lit(None).cast("string")).alias("vigente_hasta"),
        F.col("_fecha_carga").alias("version_catalogo"),
    )
