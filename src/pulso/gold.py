"""Gold: tablas de consumo definidas en SQL (src/pulso/sql/gold_*.sql) y consultas de R1.5."""
import logging
from pathlib import Path

from pyspark.sql import DataFrame

from pulso.tablas import Catalogo

log = logging.getLogger(__name__)
SQL_DIR = Path(__file__).resolve().parent / "sql"

TABLAS_GOLD = ["ventas_diarias", "ventas_mensual", "completitud_carga"]   # en orden de dependencia
CONSULTAS = ["r1_5_a_top10_comercios_julio", "r1_5_b_tasa_reverso",
             "r1_5_c_mayor_caida", "r1_5_d_activos_sin_trx_julio"]


def sql(cat: Catalogo, nombre: str) -> DataFrame:
    texto = (SQL_DIR / f"{nombre}.sql").read_text(encoding="utf-8")
    return cat.spark.sql(texto.format(**cat.sql_vars()))


def construir(cat: Catalogo) -> dict:
    filas = {}
    for t in TABLAS_GOLD:
        cat.escribir(sql(cat, f"gold_{t}"), "gold", t)
        filas[t] = cat.leer("gold", t).count()
    log.info("gold: %s", filas)
    return filas
