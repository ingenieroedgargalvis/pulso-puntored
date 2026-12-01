"""Sesion de Spark. Local: se crea con Delta Lake. Databricks: se reutiliza la del cluster."""
from pyspark.sql import DataFrame, SparkSession

from pulso.config import Config


def _no_soportado_en_serverless(e: Exception) -> bool:
    return "NOT_SUPPORTED_WITH_SERVERLESS" in str(e)


def cachear(df: DataFrame) -> DataFrame:
    """df.cache() donde se puede. El computo serverless de Databricks no admite cache/persist: ahi se
    devuelve el mismo DataFrame (solo cambia el rendimiento, no el resultado)."""
    try:
        return df.cache()
    except Exception as e:
        if _no_soportado_en_serverless(e):
            return df
        raise


def limpiar_cache(spark: SparkSession) -> None:
    """Vacia la cache entre corridas (evita reutilizar DataFrames de la ola anterior). En serverless no hay
    cache que limpiar y CLEAR CACHE no esta permitido."""
    try:
        spark.catalog.clearCache()
    except Exception as e:
        if not _no_soportado_en_serverless(e):
            raise


def obtener_spark(cfg: Config) -> SparkSession:
    if cfg.spark_master is None:  # Databricks: la sesion ya existe y trae Delta
        spark = SparkSession.builder.getOrCreate()
        for k, v in cfg.spark_conf.items():
            spark.conf.set(k, v)
        return spark

    from delta import configure_spark_with_delta_pip

    builder = (
        SparkSession.builder.appName("pulso")
        .master(cfg.spark_master)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    for k, v in cfg.spark_conf.items():
        builder = builder.config(k, v)
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
