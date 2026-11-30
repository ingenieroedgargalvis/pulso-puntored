"""Sesion de Spark. Local: se crea con Delta Lake. Databricks: se reutiliza la del cluster."""
from pyspark.sql import SparkSession

from pulso.config import Config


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
