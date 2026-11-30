"""Gold: tablas de consumo definidas en SQL (src/pulso/sql/gold_*.sql) y consultas de R1.5.

Recalculo por fechas afectadas (R3.2): silver informa las fechas de negocio cuyas transacciones cambiaron
en la corrida (fecha anterior y nueva de cada transaccion recalculada). Solo esas fechas se reescriben en
gold.ventas_diarias con replaceWhere: una transaccion de junio reversada en julio recalcula el dia de junio
y nada mas. Las tablas pequenas derivadas (mensual, completitud) se reconstruyen completas.
"""
import logging
from pathlib import Path
from typing import Optional

from pyspark.sql import DataFrame

from pulso import modelo
from pulso.tablas import Catalogo

log = logging.getLogger(__name__)
SQL_DIR = Path(__file__).resolve().parent / "sql"

CONSULTAS = ["r1_5_a_top10_comercios_julio", "r1_5_b_tasa_reverso",
             "r1_5_c_mayor_caida", "r1_5_d_activos_sin_trx_julio", "r3_1_segmento_historico_vs_actual"]


def sql(cat: Catalogo, nombre: str) -> DataFrame:
    texto = (SQL_DIR / f"{nombre}.sql").read_text(encoding="utf-8")
    return cat.spark.sql(texto.format(**cat.sql_vars()))


def predicado_fechas(fechas: list, columna: str = "fecha_negocio") -> str:
    literales = ", ".join(f"DATE'{f}'" for f in fechas)
    return f"{columna} IN ({literales})"


def escribir_por_fechas(cat: Catalogo, df: DataFrame, tabla: str, fechas: Optional[list], particion=None) -> int:
    """fechas=None: reescribe la tabla completa. Lista: reemplaza solo esas fechas (replaceWhere atomico).
    Lista vacia: no hay nada que recalcular."""
    if fechas is None or not cat.existe("gold", tabla):
        cat.escribir(df, "gold", tabla, particion=particion)
        return cat.leer("gold", tabla).count()
    if not fechas:
        return 0
    pred = predicado_fechas(fechas)
    parcial = df.where(pred)
    cat.escribir(parcial, "gold", tabla, modo="overwrite", replace_where=pred, particion=particion)
    return cat.leer("gold", tabla).where(pred).count()


PENDIENTE = "gold_pendiente"
ESQUEMA_PENDIENTE = "fecha_negocio date, todas boolean, id_corrida string, registrado_en timestamp"


def registrar_pendientes(cat: Catalogo, fechas: Optional[list], id_corrida: str) -> None:
    """Silver deja anotadas las fechas que gold debe recalcular ANTES de intentar gold. Si la corrida se
    bloquea o falla entre silver y gold, la siguiente corrida las recalcula (no se pierden cambios)."""
    from datetime import datetime, timezone
    ahora = datetime.now(timezone.utc).replace(tzinfo=None)
    filas = [(None, True, id_corrida, ahora)] if fechas is None else [(f, False, id_corrida, ahora) for f in fechas]
    if filas:
        cat.escribir(cat.spark.createDataFrame(filas, ESQUEMA_PENDIENTE), "control", PENDIENTE, modo="append")


def pendientes(cat: Catalogo) -> Optional[list]:
    """Fechas pendientes acumuladas. None = recalcular todo (hubo un reproceso total pendiente)."""
    if not cat.existe("control", PENDIENTE):
        return []
    filas = cat.leer("control", PENDIENTE).collect()
    if any(r.todas for r in filas):
        return None
    return sorted({r.fecha_negocio for r in filas if r.fecha_negocio is not None})


def limpiar_pendientes(cat: Catalogo) -> None:
    if cat.existe("control", PENDIENTE):
        cat.delta("control", PENDIENTE).delete()


def construir(cat: Catalogo, fechas: Optional[list] = None) -> dict:
    filas = {"fechas_recalculadas": "todas" if fechas is None else len(fechas)}
    filas["ventas_diarias_recalculadas"] = escribir_por_fechas(cat, sql(cat, "gold_ventas_diarias"),
                                                                "ventas_diarias", fechas)
    for t in ("ventas_mensual", "completitud_carga"):
        cat.escribir(sql(cat, f"gold_{t}"), "gold", t)
        filas[t] = cat.leer("gold", t).count()
    filas.update(modelo.construir(cat, fechas))
    log.info("gold: %s", filas)
    return filas
