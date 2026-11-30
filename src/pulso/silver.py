"""Construccion de silver: catalogos, comercios y transacciones conformadas CO + MX.

silver.transacciones: una fila por transaccion (grano) con su estado vigente. Llave global:
transaccion_id = '<pais>-<id_origen>' (unifica CO y MX sin colisiones).
Los registros que incumplen reglas de cuarentena van a control.cuarentena; los que tienen reglas con
efecto excluir_oficial quedan en silver con excluir_oficial = true (gold los filtra).
"""
import logging
from dataclasses import dataclass, field
from typing import List, Tuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pulso import calidad, catalogos, comercios, transacciones_co, transacciones_mx
from pulso.tablas import Catalogo

log = logging.getLogger(__name__)


@dataclass
class ResumenSilver:
    conteos_calidad: List[Tuple[str, str, str, int]] = field(default_factory=list)  # (fuente, regla, severidad, n)
    metricas: dict = field(default_factory=dict)


def enriquecer(df: DataFrame, productos: DataFrame, canales: DataFrame, comercios_crm: DataFrame, cfg) -> DataFrame:
    """Agrega catalogo (linea, limites, comision), canal homologado, banderas de prueba y de CRM."""
    prods = productos.select("pais", "producto_cod", "linea_negocio_origen", "linea_negocio_corporativa",
                             "comision_tipo", "comision_valor", "monto_min", "monto_max",
                             F.lit(True).alias("producto_en_catalogo"))
    can = canales.select("pais", F.col("codigo_origen").alias("canal_origen"), "canal")
    crm = comercios_crm.select("pais", "comercio_id", F.lit(True).alias("comercio_en_crm")).distinct()
    df = (df.join(prods, ["pais", "producto_cod"], "left")
            .join(can, ["pais", "canal_origen"], "left")
            .join(crm, ["pais", "comercio_id"], "left"))

    calc = (F.when(F.col("comision_tipo") == "FIJA", F.col("comision_valor"))
             .when(F.col("comision_tipo") == "PORCENTAJE", F.round(F.col("valor") * F.col("comision_valor") / 100, 2)))
    pruebas = cfg.homologaciones.get("pruebas", {})
    es_prueba = F.lit(False)
    for pais, ids in (pruebas.get("comercios") or {}).items():
        if ids:
            es_prueba = es_prueba | ((F.col("pais") == pais) & F.col("comercio_id").isin([int(i) for i in ids]))
    for pais, cods in (pruebas.get("productos") or {}).items():
        if cods:
            es_prueba = es_prueba | ((F.col("pais") == pais) & F.col("producto_cod").isin(list(cods)))
    return (df.withColumn("comision", F.coalesce("comision_origen", calc).cast("decimal(18,2)"))
              .withColumn("comision_imputada", F.col("comision_origen").isNull() & calc.isNotNull())
              .withColumn("es_prueba", es_prueba)
              .withColumn("producto_en_catalogo", F.coalesce("producto_en_catalogo", F.lit(False)))
              .withColumn("comercio_en_crm", F.coalesce("comercio_en_crm", F.lit(False))))


COLUMNAS_SILVER = [
    "transaccion_id", "pais", "id_origen", "comercio_id", "producto_cod", "sku_origen",
    "canal_origen", "canal", "linea_negocio_origen", "linea_negocio_corporativa", "moneda",
    "valor", "comision", "comision_origen", "comision_imputada", "monto_min", "monto_max",
    "estado_origen", "estado", "codigo_respuesta", "fecha_hora_local", "fecha_negocio",
    "fecha_hora_utc", "actualizado_utc", "eliminada", "es_prueba", "producto_en_catalogo",
    "comercio_en_crm", "excluir_oficial", "reglas_advertidas", "referencia_hash",
    "documento_cliente_hash", "orden_cambio", "n_versiones_origen", "_ola_ultimo_cambio",
    "_archivo_ultimo_cambio",
]


def construir(cat: Catalogo, id_corrida: str, ola: str) -> ResumenSilver:
    """Reconstruye silver desde bronze. Limpia la cache de Spark al inicio y al final: con varias olas en la
    misma sesion, un DataFrame cacheado en la ola anterior puede reutilizarse en la siguiente con datos
    viejos (se detecto con comercio_en_crm: los comercios nuevos del CRM de julio no se veian)."""
    cat.spark.catalog.clearCache()
    try:
        return _construir(cat, id_corrida, ola)
    finally:
        cat.spark.catalog.clearCache()


def _construir(cat: Catalogo, id_corrida: str, ola: str) -> ResumenSilver:
    cfg = cat.cfg
    res = ResumenSilver()

    # ------------------------------------------------------------ catalogos
    tax = catalogos.taxonomia(cat.leer("bronze", "cat_taxonomia"))
    can = catalogos.canales(cat.leer("bronze", "cat_canales"))
    prod = catalogos.productos(cat.leer("bronze", "cat_productos"), tax, cfg)
    cat.escribir(tax, "silver", "lineas_negocio")
    cat.escribir(can, "silver", "canales")
    cat.escribir(prod, "silver", "productos")
    tax, can, prod = (cat.leer("silver", t) for t in ("lineas_negocio", "canales", "productos"))

    # ------------------------------------------------------------ comercios
    snaps = comercios.snapshots(cat.leer("bronze", "crm_comercios"), cfg)
    r_com = calidad.aplicar(snaps, "comercios", cfg)
    res.conteos_calidad += [("crm_comercios", *c[1:]) for c in r_com.conteos]
    cat.escribir(r_com.validos, "silver", "comercios_snapshot")
    snaps = cat.leer("silver", "comercios_snapshot")
    cat.escribir(comercios.actuales(snaps), "silver", "comercios")

    cuarentenas = []

    # ------------------------------------------------------------ Colombia
    ev = transacciones_co.eventos(cat.leer("bronze", "co_transacciones_cdc"))
    r_ev = calidad.aplicar(ev, "eventos_co", cfg)
    res.conteos_calidad += [("co_transacciones_cdc", *c[1:]) for c in r_ev.conteos]
    cuarentenas.append(calidad.a_cuarentena(r_ev.cuarentena.drop("after"), "co_transacciones_cdc",
                                            "eventos_co", "_hash_linea", id_corrida))
    ev_ok = r_ev.validos
    res.metricas["co_eventos"] = ev_ok.count()
    res.metricas["co_tombstones"] = ev_ok.where("es_tombstone").count()
    res.metricas["co_eventos_duplicados"] = (ev_ok.where(~F.col("es_tombstone")).count()
                                             - ev_ok.where(~F.col("es_tombstone")).dropDuplicates(["trx_id", "lsn"]).count())
    co = transacciones_co.conformar(transacciones_co.estado_vigente(ev_ok), cfg)

    # ------------------------------------------------------------ Mexico
    bmx = cat.leer("bronze", "mx_transacciones")
    arch = transacciones_mx.archivos(bmx)
    r_arch = calidad.aplicar(arch, "archivos_mx", cfg)
    res.conteos_calidad += [("mx_transacciones", *c[1:]) for c in r_arch.conteos]
    cat.escribir(r_arch.validos.withColumn("id_corrida", F.lit(id_corrida)), "control", "validacion_archivos_mx")

    lin = transacciones_mx.lineas(bmx)
    r_lin = calidad.aplicar(lin, "lineas_mx", cfg)
    res.conteos_calidad += [("mx_transacciones", *c[1:]) for c in r_lin.conteos]
    cuarentenas.append(calidad.a_cuarentena(r_lin.cuarentena, "mx_transacciones", "lineas_mx", "_hash_linea", id_corrida))
    reg = transacciones_mx.registros(r_lin.validos, cfg)
    res.metricas["mx_lineas"] = reg.count()
    vig_mx = transacciones_mx.estado_vigente(reg)
    mx = transacciones_mx.conformar(vig_mx, prod)

    # ------------------------------------------------------------ comun
    trx = enriquecer(co.unionByName(mx), prod, can, snaps, cfg)
    r_trx = calidad.aplicar(trx, "transacciones", cfg, agrupar_por="pais")
    fuente_de = {"CO": "co_transacciones_cdc", "MX": "mx_transacciones"}
    res.conteos_calidad += [(fuente_de[g], *c) for g, *c in r_trx.conteos]
    for pais, n in trx.groupBy("pais").count().collect():
        res.metricas[f"{pais.lower()}_transacciones"] = n
    q_trx = r_trx.cuarentena.withColumnRenamed("_ola_ultimo_cambio", "_ola")
    for pais, fuente in fuente_de.items():
        cuarentenas.append(calidad.a_cuarentena(q_trx.where(F.col("pais") == pais), fuente, "transacciones",
                                                "transaccion_id", id_corrida))
    cat.escribir(r_trx.validos.select(*COLUMNAS_SILVER), "silver", "transacciones", particion="fecha_negocio")

    q = cuarentenas[0]
    for c in cuarentenas[1:]:
        q = q.unionByName(c)
    cat.escribir(q, "control", "cuarentena")
    log.info("silver: metricas %s", res.metricas)
    return res
