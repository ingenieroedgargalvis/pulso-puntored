"""Construccion de silver: catalogos, comercios y transacciones conformadas CO + MX.

silver.transacciones: una fila por transaccion (grano) con su estado vigente. Llave global:
transaccion_id = '<pais>-<id_origen>' (unifica CO y MX sin colisiones).

Incrementalidad (DECISIONES.md D-14):
- Lote = filas de bronze de archivos que todavia no pasaron por silver (control.archivos_procesados_silver).
  Si una corrida fallo despues de bronze, sus archivos siguen pendientes y entran en la siguiente.
- Los cambios del lote se guardan sin duplicados en silver.co_eventos (trx_id, lsn) y silver.mx_registros
  (archivo, linea). Para cada transaccion tocada por el lote se RECALCULA el estado vigente con TODOS sus
  cambios conocidos y se aplica a silver.transacciones con MERGE (inserta, actualiza o borra si paso a
  cuarentena). Asi un borrado que llega antes que la creacion, un duplicado en otra ola o un reverso tardio
  dan el mismo resultado que una carga completa.
- Reproceso total (sobrescribe en vez de MERGE): primera corrida, o llego una version nueva de un catalogo
  (cambian lineas, limites o comisiones de transacciones ya cargadas).
- Comercios que entran al CRM despues de sus transacciones: se re-evalua comercio_en_crm de las filas
  marcadas sin CRM (miembro tardio de la dimension).
"""
import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import List, Optional, Tuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from pulso import calidad, catalogos, comercios, transacciones_co, transacciones_mx
from pulso.spark import limpiar_cache
from pulso.tablas import Catalogo

log = logging.getLogger(__name__)

PROCESADOS = "archivos_procesados_silver"
FUENTE_DE_PAIS = {"CO": "co_transacciones_cdc", "MX": "mx_transacciones"}
REGLA_SIN_CRM = "TRX_COMERCIO_SIN_CRM"


@dataclass
class ResumenSilver:
    conteos_calidad: List[Tuple[str, str, str, int]] = field(default_factory=list)  # (fuente, regla, severidad, n)
    metricas: dict = field(default_factory=dict)
    reproceso_total: bool = False
    fechas_afectadas: Optional[list] = None          # None = todas (reproceso total)
    cuarentena: int = 0                              # registros enviados a cuarentena en esta corrida
    leidas: dict = field(default_factory=dict)       # filas de bronze leidas por fuente en esta corrida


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

ESQUEMA_PROCESADOS = T.StructType([
    T.StructField("fuente", T.StringType()), T.StructField("archivo", T.StringType()),
    T.StructField("id_corrida", T.StringType()), T.StructField("procesado_en", T.TimestampType()),
])


# ---------------------------------------------------------------------------------------------- utilidades
def _pendientes(cat: Catalogo, fuente: str) -> DataFrame:
    """Filas de bronze de archivos que aun no pasaron por silver."""
    b = cat.leer("bronze", fuente)
    if cat.existe("control", PROCESADOS):
        hechos = (cat.leer("control", PROCESADOS).where(F.col("fuente") == fuente)
                  .select(F.col("archivo").alias("_archivo")))
        b = b.join(hechos, "_archivo", "left_anti")
    return b


def _archivos(df: DataFrame) -> List[str]:
    return [r[0] for r in df.select("_archivo").distinct().collect()]


def _insertar_nuevos(cat: Catalogo, capa: str, tabla: str, df: DataFrame, llaves: List[str], total: bool) -> None:
    """Total: sobrescribe. Incremental: MERGE que solo inserta filas cuya llave no existe (tolera duplicados
    entre corridas y re-ejecuciones)."""
    if total or not cat.existe(capa, tabla):
        cat.escribir(df, capa, tabla)
        return
    cond = " AND ".join(f"t.{k} = s.{k}" for k in llaves)
    cat.delta(capa, tabla).alias("t").merge(df.alias("s"), cond).whenNotMatchedInsertAll().execute()


def _fechas(df: DataFrame) -> set:
    return {r[0] for r in df.select("fecha_negocio").where(F.col("fecha_negocio").isNotNull()).distinct().collect()}


def construir(cat: Catalogo, id_corrida: str, ola: str, forzar_total: bool = False) -> ResumenSilver:
    """Limpia la cache de Spark al inicio y al final: con varias olas en la misma sesion, un DataFrame
    cacheado en la ola anterior puede reutilizarse en la siguiente con datos viejos (DECISIONES.md, incidencias)."""
    limpiar_cache(cat.spark)
    try:
        return _construir(cat, id_corrida, ola, forzar_total)
    finally:
        limpiar_cache(cat.spark)


# ---------------------------------------------------------------------------------------------- construccion
def _construir(cat: Catalogo, id_corrida: str, ola: str, forzar_total: bool) -> ResumenSilver:
    cfg = cat.cfg
    res = ResumenSilver()
    procesados = {}   # fuente -> archivos que esta corrida deja procesados

    # ------------------------------------------------------------ catalogos (pequenos: siempre completos)
    pend_cat = {f: _archivos(_pendientes(cat, f)) for f in ("cat_productos", "cat_canales", "cat_taxonomia")}
    tax = catalogos.taxonomia(cat.leer("bronze", "cat_taxonomia"))
    can = catalogos.canales(cat.leer("bronze", "cat_canales"))
    prod = catalogos.productos(cat.leer("bronze", "cat_productos"), tax, cfg)
    cat.escribir(tax, "silver", "lineas_negocio")
    cat.escribir(can, "silver", "canales")
    cat.escribir(prod, "silver", "productos")
    tax, can, prod = (cat.leer("silver", t) for t in ("lineas_negocio", "canales", "productos"))
    procesados.update(pend_cat)

    total = forzar_total or not cat.existe("silver", "transacciones") or any(pend_cat.values())
    res.reproceso_total = total
    log.info("silver: modo %s", "REPROCESO TOTAL" if total else "incremental")

    # ------------------------------------------------------------ comercios (CRM completo: ~2 mil x semanas)
    pend_crm = _archivos(_pendientes(cat, "crm_comercios"))
    snaps = comercios.snapshots(cat.leer("bronze", "crm_comercios"), cfg)
    r_com = calidad.aplicar(snaps, "comercios", cfg)
    res.conteos_calidad += [("crm_comercios", *c[1:]) for c in r_com.conteos]
    cat.escribir(r_com.validos, "silver", "comercios_snapshot")
    snaps = cat.leer("silver", "comercios_snapshot")
    cat.escribir(comercios.actuales(snaps), "silver", "comercios")
    procesados["crm_comercios"] = pend_crm
    res.leidas["crm_comercios"] = cat.leer("bronze", "crm_comercios").where(F.col("_archivo").isin(pend_crm)).count() \
        if pend_crm else 0

    cuarentenas = []

    # ------------------------------------------------------------ Colombia
    b_co = cat.leer("bronze", "co_transacciones_cdc") if total else _pendientes(cat, "co_transacciones_cdc")
    procesados["co_transacciones_cdc"] = _archivos(b_co)
    ev = transacciones_co.eventos(b_co)
    r_ev = calidad.aplicar(ev, "eventos_co", cfg)
    res.conteos_calidad += [("co_transacciones_cdc", *c[1:]) for c in r_ev.conteos]
    cuarentenas.append(calidad.a_cuarentena(r_ev.cuarentena.drop("after"), "co_transacciones_cdc",
                                            "eventos_co", "_hash_linea", id_corrida))
    ev_ok = r_ev.validos
    nuevos_co = transacciones_co.eventos_unicos(ev_ok)
    n_ev, n_tomb, n_unicos = ev_ok.count(), ev_ok.where("es_tombstone").count(), nuevos_co.count()
    res.leidas["co_transacciones_cdc"] = n_ev + r_ev.cuarentena.count()
    antes = cat.leer("silver", "co_eventos").count() if (not total and cat.existe("silver", "co_eventos")) else 0
    _insertar_nuevos(cat, "silver", "co_eventos", nuevos_co, ["trx_id", "lsn"], total)
    insertados = cat.leer("silver", "co_eventos").count() - antes
    res.metricas.update(co_eventos=n_ev, co_tombstones=n_tomb,
                        co_duplicados_en_lote=n_ev - n_tomb - n_unicos,
                        co_duplicados_de_corridas_previas=n_unicos - insertados)
    cambios_co = cat.leer("silver", "co_eventos")
    if not total:
        cambios_co = cambios_co.join(nuevos_co.select("trx_id").distinct(), "trx_id", "left_semi")
    co = transacciones_co.conformar(transacciones_co.estado_vigente(cambios_co), cfg)

    # ------------------------------------------------------------ Mexico
    b_mx = cat.leer("bronze", "mx_transacciones") if total else _pendientes(cat, "mx_transacciones")
    procesados["mx_transacciones"] = _archivos(b_mx)
    arch = transacciones_mx.archivos(b_mx)
    r_arch = calidad.aplicar(arch, "archivos_mx", cfg)
    res.conteos_calidad += [("mx_transacciones", *c[1:]) for c in r_arch.conteos]
    arch_ok = r_arch.validos.withColumn("id_corrida", F.lit(id_corrida))
    if total or not cat.existe("control", "validacion_archivos_mx"):
        cat.escribir(arch_ok, "control", "validacion_archivos_mx")
    else:
        (cat.delta("control", "validacion_archivos_mx").alias("t")
         .merge(arch_ok.alias("s"), "t.archivo = s.archivo")
         .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())

    lin = transacciones_mx.lineas(b_mx)
    r_lin = calidad.aplicar(lin, "lineas_mx", cfg)
    res.conteos_calidad += [("mx_transacciones", *c[1:]) for c in r_lin.conteos]
    cuarentenas.append(calidad.a_cuarentena(r_lin.cuarentena, "mx_transacciones", "lineas_mx", "_hash_linea", id_corrida))
    reg = transacciones_mx.registros(r_lin.validos, cfg).dropDuplicates(["_archivo", "_hash_linea"])
    res.leidas["mx_transacciones"] = lin.count()
    res.metricas["mx_lineas"] = res.leidas["mx_transacciones"]
    _insertar_nuevos(cat, "silver", "mx_registros", reg, ["_archivo", "_hash_linea"], total)
    regs_mx = cat.leer("silver", "mx_registros")
    if not total:
        regs_mx = regs_mx.join(reg.select("id_origen").distinct(), "id_origen", "left_semi")
    mx = transacciones_mx.conformar(transacciones_mx.estado_vigente(regs_mx), prod)

    # ------------------------------------------------------------ comun: calidad y aplicacion a silver
    trx = enriquecer(co.unionByName(mx), prod, can, snaps, cfg)
    r_trx = calidad.aplicar(trx, "transacciones", cfg, agrupar_por="pais")
    res.conteos_calidad += [(FUENTE_DE_PAIS[g], *c) for g, *c in r_trx.conteos]
    for pais, n in trx.groupBy("pais").count().collect():
        res.metricas[f"{pais.lower()}_transacciones_recalculadas"] = n
    q_trx = r_trx.cuarentena.withColumnRenamed("_ola_ultimo_cambio", "_ola")
    for pais, fuente in FUENTE_DE_PAIS.items():
        cuarentenas.append(calidad.a_cuarentena(q_trx.where(F.col("pais") == pais), fuente, "transacciones",
                                                "transaccion_id", id_corrida))

    validos = r_trx.validos.select(*COLUMNAS_SILVER)
    if total:
        cat.escribir(validos, "silver", "transacciones", particion="fecha_negocio")
        res.fechas_afectadas = None
    else:
        en_q = (r_trx.cuarentena.withColumn("reglas_advertidas", F.array().cast("array<string>"))
                .select(*COLUMNAS_SILVER))
        src = (validos.withColumn("_en_cuarentena", F.lit(False))
               .unionByName(en_q.withColumn("_en_cuarentena", F.lit(True))))
        llaves = src.select("transaccion_id")
        fechas = _fechas(cat.leer("silver", "transacciones").join(llaves, "transaccion_id", "left_semi")) | _fechas(validos)
        set_cols = {c: f"s.{c}" for c in COLUMNAS_SILVER}
        (cat.delta("silver", "transacciones").alias("t")
         .merge(src.alias("s"), "t.transaccion_id = s.transaccion_id")
         # Defensa: el estado recalculado nunca puede ser mas viejo que el guardado.
         .whenMatchedDelete(condition="s._en_cuarentena AND s.orden_cambio >= t.orden_cambio")
         .whenMatchedUpdate(condition="NOT s._en_cuarentena AND s.orden_cambio >= t.orden_cambio", set=set_cols)
         .whenNotMatchedInsert(condition="NOT s._en_cuarentena", values=set_cols)
         .execute())
        res.fechas_afectadas = sorted(fechas)
        if pend_crm:
            res.metricas["comercios_tardios_reasignados"] = _reevaluar_crm(cat, snaps)

    # ------------------------------------------------------------ cuarentena (historia por corrida)
    q = cuarentenas[0]
    for c in cuarentenas[1:]:
        q = q.unionByName(c)
    cat.escribir(q, "control", "cuarentena", modo="overwrite" if total else "append")
    res.cuarentena = cat.leer("control", "cuarentena").where(F.col("id_corrida") == id_corrida).count()

    # ------------------------------------------------------------ marcar archivos procesados
    ahora = datetime.now(timezone.utc).replace(tzinfo=None)
    filas = [(f, a, id_corrida, ahora) for f, archivos in procesados.items() for a in archivos]
    if filas:
        cat.escribir(cat.spark.createDataFrame(filas, ESQUEMA_PROCESADOS), "control", PROCESADOS,
                     modo="overwrite" if (total and not cat.existe("control", PROCESADOS)) else "append")
    log.info("silver: metricas %s; fechas afectadas %s", res.metricas,
             "todas" if res.fechas_afectadas is None else len(res.fechas_afectadas))
    return res


def _reevaluar_crm(cat: Catalogo, snaps: DataFrame) -> int:
    """Transacciones marcadas sin CRM cuyo comercio ya aparece en algun snapshot: se corrige la bandera y se
    quita la advertencia. No cambia cifras de gold (la bandera no excluye de las cifras oficiales)."""
    crm = snaps.select("pais", "comercio_id").distinct()
    t = cat.leer("silver", "transacciones").where(~F.col("comercio_en_crm")).select("transaccion_id", "pais", "comercio_id")
    n = t.join(crm, ["pais", "comercio_id"], "left_semi").count()
    if n:
        (cat.delta("silver", "transacciones").alias("t")
         .merge(crm.alias("s"), "t.pais = s.pais AND t.comercio_id = s.comercio_id AND NOT t.comercio_en_crm")
         .whenMatchedUpdate(set={"comercio_en_crm": "true",
                                 "reglas_advertidas": f"array_remove(t.reglas_advertidas, '{REGLA_SIN_CRM}')"})
         .execute())
    return n
