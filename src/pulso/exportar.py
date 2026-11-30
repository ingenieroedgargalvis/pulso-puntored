"""Exportes CSV a resultados/ (coma, punto decimal, encabezado), con el formato de la seccion 7.1."""
import logging
import os

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pulso import gold
from pulso.tablas import Catalogo

log = logging.getLogger(__name__)

COLUMNAS_DIARIAS = ["fecha_negocio", "pais", "linea_negocio_corporativa", "trx_efectivas",
                    "valor_efectivo_local", "ingreso_comision_local", "trx_reversadas", "trx_rechazadas"]
COLUMNAS_MENSUAL = ["mes", "pais", "trx_efectivas", "valor_efectivo_local", "ingreso_comision_local",
                    "trx_reversadas"]


def a_csv(df: DataFrame, ruta: str) -> int:
    """El volumen de gold es pequeno: se escribe un solo CSV con pandas (en Databricks la ruta es un Volume)."""
    os.makedirs(os.path.dirname(ruta), exist_ok=True)
    for c, t in df.dtypes:
        if t.startswith("array"):
            df = df.withColumn(c, F.array_join(c, "|"))
    pdf = df.toPandas()
    pdf.to_csv(ruta, index=False, sep=",", decimal=".", encoding="utf-8", lineterminator="\n")
    return len(pdf)


def exportar(cat: Catalogo) -> dict:
    base = cat.cfg.resultados_dir
    out = {}
    d = cat.leer("gold", "ventas_diarias").select(*COLUMNAS_DIARIAS).orderBy("fecha_negocio", "pais", "linea_negocio_corporativa")
    out["gold_ventas_diarias"] = a_csv(d, f"{base}/gold_ventas_diarias.csv")
    m = cat.leer("gold", "ventas_mensual").select(*COLUMNAS_MENSUAL).orderBy("mes", "pais")
    out["gold_ventas_mensual"] = a_csv(m, f"{base}/gold_ventas_mensual.csv")
    out["completitud_carga"] = a_csv(cat.leer("gold", "completitud_carga").orderBy("fecha_negocio", "pais"),
                                     f"{base}/completitud_carga.csv")
    for q in gold.CONSULTAS:
        out[q] = a_csv(gold.sql(cat, q), f"{base}/consultas_sql/{q}.csv")
    log.info("exportes: %s", out)
    return out
