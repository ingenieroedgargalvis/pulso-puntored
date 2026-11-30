"""Exportes CSV a resultados/ (coma, punto decimal, encabezado), con el formato de la seccion 7.1."""
import logging
import os

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pulso import gold, scd2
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

    # SCD2 (R3.1): resumen exigido + diagnostico de versiones falsas evitadas por la normalizacion.
    dim = cat.leer("gold", "dim_comercio")
    res = scd2.resumen(dim)
    out["scd2_resumen"] = a_csv(res, f"{base}/scd2_resumen.csv")
    r = res.collect()[0]
    ingenuas = scd2.versiones_ingenuas(cat.leer("bronze", "crm_comercios"))
    diag = cat.spark.createDataFrame(
        [(int(r.comercios), int(r.versiones_totales), int(ingenuas), int(ingenuas) - int(r.versiones_totales))],
        "comercios long, versiones_con_normalizacion long, versiones_comparando_valores_crudos long, "
        "versiones_falsas_evitadas long")
    out["scd2_diagnostico"] = a_csv(diag, f"{base}/scd2_diagnostico.csv")

    # Observabilidad (R3.4)
    if cat.existe("control", "bitacora_corridas"):
        bit = cat.leer("control", "bitacora_corridas").orderBy("inicio", "paso", "fuente")
        out["bitacora_corridas"] = a_csv(bit, f"{base}/bitacora_corridas.csv")
    if cat.existe("control", "alertas"):
        out["alertas"] = a_csv(cat.leer("control", "alertas").orderBy("registrado_en", "alerta"),
                               f"{base}/alertas.csv")
    log.info("exportes: %s", out)
    return out
