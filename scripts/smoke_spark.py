"""Prueba de humo: Spark + Delta arrancan, escriben y leen una tabla Delta."""
import shutil
import tempfile

import pyspark
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

builder = (
    SparkSession.builder.appName("smoke")
    .master("local[*]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.ui.enabled", "false")
)
spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

path = tempfile.mkdtemp()
try:
    spark.range(5).write.format("delta").mode("overwrite").save(path)
    n = spark.read.format("delta").load(path).count()
    hist = spark.sql(f"DESCRIBE HISTORY delta.`{path}`").count()
    print(f"pyspark={pyspark.__version__} spark={spark.version} delta_rows={n} delta_versions={hist}")
    print("SMOKE_OK" if n == 5 else "SMOKE_FAIL")
finally:
    spark.stop()
    shutil.rmtree(path, ignore_errors=True)
