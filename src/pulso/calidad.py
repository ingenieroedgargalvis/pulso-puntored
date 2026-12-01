"""Motor de reglas de calidad. Las reglas se declaran en conf/reglas_calidad.yaml; aqui solo se evaluan.

Etapas y columnas que pueden usar las condiciones:
- eventos_co:    eventos CDC parseados (trx_id, op, lsn, after.*).
- lineas_mx:     lineas de datos de MX (n_campos, encabezado_ok, campos crudos).
- archivos_mx:   un registro por archivo de MX (archivo, dia_operacion, filas_cargadas, suma_cargada,
                 trl_conteo, trl_suma, encabezado_ok).
- transacciones: transaccion conformada CO/MX con su estado vigente (columnas de silver.transacciones
                 antes de las banderas de calidad: valor, estado, fecha_negocio, producto_cod,
                 linea_negocio_corporativa, canal, monto_min, monto_max, es_prueba, eliminada,
                 comision_imputada, comercio_en_crm, ...).
- comercios:     filas normalizadas del CRM.

Resultado de aplicar una etapa:
- validos:    registros que siguen (con columnas `reglas_advertidas` y, si aplica, `excluir_oficial`
              y `dia_incompleto`).
- cuarentena: registros que no siguen, con `reglas_incumplidas`.
- conteos:    lista de (grupo, regla, severidad, registros_afectados).
"""
from dataclasses import dataclass
from typing import List, Tuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pulso.config import Config
from pulso.spark import cachear


@dataclass
class Resultado:
    validos: DataFrame
    cuarentena: DataFrame
    conteos: List[Tuple[object, str, str, int]]   # (grupo, regla, severidad, registros_afectados)


def reglas_de(cfg: Config, etapa: str) -> list:
    return [r for r in cfg.reglas if r["etapa"] == etapa]


def _cualquiera(ids: List[str]):
    return F.lit(False) if not ids else F.greatest(*[F.col(f"_r_{i}") for i in ids], F.lit(False))


def aplicar(df: DataFrame, etapa: str, cfg: Config, agrupar_por: str = None) -> Resultado:
    """Evalua las reglas de la etapa. Con `agrupar_por`, los conteos son (grupo, regla, severidad, n);
    sin el, (None, regla, severidad, n)."""
    reglas = reglas_de(cfg, etapa)
    for r in reglas:
        df = df.withColumn(f"_r_{r['id']}", F.coalesce(F.expr(r["condicion"]).cast("boolean"), F.lit(False)))
    df = cachear(df)   # evita recalcular las reglas entre el conteo y la separacion validos/cuarentena

    conteos = []
    if reglas:
        aggs = [F.sum(F.col(f"_r_{r['id']}").cast("long")).alias(r["id"]) for r in reglas]
        filas = (df.groupBy(agrupar_por).agg(*aggs) if agrupar_por else df.agg(*aggs)).collect()
        for fila in filas:
            grupo = fila[agrupar_por] if agrupar_por else None
            conteos += [(grupo, r["id"], r["severidad"], int(fila[r["id"]] or 0)) for r in reglas]

    ids_q = [r["id"] for r in reglas if r["severidad"] == "cuarentena"]
    ids_adv = [r["id"] for r in reglas if r["severidad"] == "advierte"]
    ids_excl = [r["id"] for r in reglas if r.get("efecto") == "excluir_oficial"]
    ids_dia = [r["id"] for r in reglas if r.get("efecto") == "dia_incompleto"]

    def lista(ids):
        return F.filter(F.array(*[F.when(F.col(f"_r_{i}"), F.lit(i)) for i in ids]), lambda x: x.isNotNull()) \
            if ids else F.array().cast("array<string>")

    marcado = (df.withColumn("_en_cuarentena", _cualquiera(ids_q))
                 .withColumn("reglas_incumplidas", lista(ids_q))
                 .withColumn("reglas_advertidas", lista(ids_adv)))
    if ids_excl:
        marcado = marcado.withColumn("excluir_oficial", _cualquiera(ids_excl))
    if ids_dia:
        marcado = marcado.withColumn("dia_incompleto", _cualquiera(ids_dia))
    temporales = [f"_r_{r['id']}" for r in reglas]
    validos = marcado.where(~F.col("_en_cuarentena")).drop("_en_cuarentena", "reglas_incumplidas", *temporales)
    cuarentena = marcado.where(F.col("_en_cuarentena")).drop("_en_cuarentena", "reglas_advertidas", *temporales)
    return Resultado(validos, cuarentena, conteos)


def a_cuarentena(df: DataFrame, fuente: str, etapa: str, id_col: str, id_corrida: str) -> DataFrame:
    """Formato comun de control.cuarentena: el registro completo queda como JSON para poder revisarlo."""
    payload_cols = [c for c in df.columns if c != "reglas_incumplidas"]
    return df.select(
        F.lit(fuente).alias("fuente"),
        F.lit(etapa).alias("etapa"),
        F.col(id_col).cast("string").alias("registro_id"),
        F.col("reglas_incumplidas"),
        F.to_json(F.struct(*payload_cols)).alias("registro"),
        (F.col("_ola") if "_ola" in df.columns else F.lit(None).cast("string")).alias("ola"),
        F.lit(id_corrida).alias("id_corrida"),
        F.current_timestamp().alias("registrado_en"),
    )
