"""Punto de entrada: procesa una ola por ejecucion (o varias, en orden).

    python -m pulso.run --ola ola_1
    python -m pulso.run --ola ola_2
    python -m pulso.run --todas            # todas las olas encontradas en la landing, en orden

Cada ola es una corrida independiente con id_corrida propio:
bronze (solo archivos nuevos) -> silver -> calidad (umbral de bloqueo) -> gold -> exportes.
"""
import argparse
import logging
import sys
import time
from contextlib import contextmanager
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql import types as T

from pulso import alertas, bronze, config, exportar, gold, modelo, silver
from pulso.spark import limpiar_cache, obtener_spark
from pulso.tablas import Catalogo

log = logging.getLogger("pulso")

ESQUEMA_BITACORA = T.StructType([
    T.StructField("id_corrida", T.StringType()), T.StructField("ola", T.StringType()),
    T.StructField("paso", T.StringType()), T.StructField("fuente", T.StringType()),
    T.StructField("filas_leidas", T.LongType()), T.StructField("filas_escritas", T.LongType()),
    T.StructField("filas_cuarentena", T.LongType()), T.StructField("inicio", T.TimestampType()),
    T.StructField("fin", T.TimestampType()), T.StructField("duracion_s", T.DoubleType()),
    T.StructField("estado", T.StringType()), T.StructField("detalle", T.StringType()),
])
ESQUEMA_CALIDAD = T.StructType([
    T.StructField("id_corrida", T.StringType()), T.StructField("ola", T.StringType()),
    T.StructField("fuente", T.StringType()), T.StructField("regla", T.StringType()),
    T.StructField("severidad", T.StringType()), T.StructField("registros_afectados", T.LongType()),
    T.StructField("registrado_en", T.TimestampType()),
])


class CorridaBloqueada(Exception):
    """La calidad de la corrida supera un umbral de bloqueo: no se publica gold."""


def _ahora():
    return datetime.now(timezone.utc).replace(tzinfo=None)


class Bitacora:
    """Bitacora de corridas (R3.4): un registro por paso y fuente."""

    def __init__(self, cat: Catalogo, id_corrida: str, ola: str):
        self.cat, self.id_corrida, self.ola, self.filas = cat, id_corrida, ola, []

    def registrar(self, paso, fuente=None, leidas=None, escritas=None, cuarentena=None,
                  inicio=None, estado="OK", detalle=None):
        fin = _ahora()
        inicio = inicio or fin
        self.filas.append((self.id_corrida, self.ola, paso, fuente,
                           None if leidas is None else int(leidas), None if escritas is None else int(escritas),
                           None if cuarentena is None else int(cuarentena), inicio, fin,
                           round((fin - inicio).total_seconds(), 2), estado, detalle))

    @contextmanager
    def paso(self, nombre, fuente=None):
        inicio, info = _ahora(), {}
        try:
            yield info
            self.registrar(nombre, fuente, info.get("leidas"), info.get("escritas"),
                           info.get("cuarentena"), inicio, "OK", info.get("detalle"))
        except Exception as e:
            self.registrar(nombre, fuente, inicio=inicio, estado="FALLIDA", detalle=str(e)[:500])
            raise

    def guardar(self):
        """Se llama en un finally: si falla, se registra en el log sin ocultar el error original de la corrida."""
        if not self.filas:
            return
        try:
            df = self.cat.spark.createDataFrame(self.filas, ESQUEMA_BITACORA)
            self.cat.escribir(df, "control", "bitacora_corridas", modo="append")
            self.filas = []          # evita duplicar si se guarda mas de una vez en la corrida
        except Exception:
            log.exception("no se pudo guardar la bitacora de %s; filas: %s", self.id_corrida, self.filas)


@contextmanager
def candado(cfg):
    """Evita dos corridas simultaneas sobre las mismas tablas locales (Delta no lo impide y dos escritores
    concurrentes pueden dejar tablas a medio crear). En Databricks lo garantiza el Job con
    max_concurrent_runs = 1, por eso aqui solo aplica en local."""
    if not cfg.es_local:
        yield
        return
    import os
    os.makedirs(cfg.storage_root, exist_ok=True)
    ruta = os.path.join(cfg.storage_root, "_corrida_en_curso.lock")
    try:
        fd = os.open(ruta, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    except FileExistsError:
        raise CorridaBloqueada(
            f"ya hay una corrida en curso ({ruta}). Si no es asi (la anterior se interrumpio), borre el archivo.")
    try:
        os.write(fd, f"{os.getpid()} {_ahora():%Y-%m-%dT%H:%M:%S}".encode())
        os.close(fd)
        yield
    finally:
        os.remove(ruta)


def verificar_umbrales(cat: Catalogo, id_corrida: str, leidas: dict) -> list:
    """% de registros enviados a cuarentena EN ESTA CORRIDA frente a las filas de bronze leidas en ella."""
    umbral = float(cat.cfg.umbrales.get("cuarentena_max_pct", 100))
    minimo = int(cat.cfg.umbrales.get("cuarentena_min_registros", 0))
    q = {r["fuente"]: r["count"] for r in cat.leer("control", "cuarentena")
         .where(F.col("id_corrida") == id_corrida).groupBy("fuente").count().collect()}
    hallazgos = []
    for fuente in ("co_transacciones_cdc", "mx_transacciones"):
        total, n = leidas.get(fuente, 0), q.get(fuente, 0)
        pct = 100.0 * n / total if total else 0.0
        hallazgos.append((fuente, n, total, round(pct, 3)))
        if pct > umbral and n >= minimo:
            raise CorridaBloqueada(f"{fuente}: {n} registros ({pct:.2f}%) en cuarentena superan el umbral "
                                   f"de {umbral}% (minimo {minimo} registros)")
    return hallazgos


def procesar(cat: Catalogo, olas: list, exportar_resultados: bool = True, forzar_total: bool = False) -> str:
    """Una corrida = ingesta de las olas indicadas + silver + gold. Normalmente una ola por corrida;
    con varias olas es la 'carga completa' (todas en una sola corrida)."""
    etiqueta = "+".join(olas)
    id_corrida = f"{etiqueta}-{_ahora():%Y%m%dT%H%M%S}"
    bit = Bitacora(cat, id_corrida, etiqueta)
    log.info("=== corrida %s ===", id_corrida)
    t0 = time.time()
    limpiar_cache(cat.spark)   # cada corrida parte sin DataFrames cacheados de la anterior
    ev = alertas.Evaluador(cat, id_corrida)
    try:
        for ola in olas:
            for nombre in bronze.FUENTES:
                with bit.paso("bronze", nombre) as info:
                    r = bronze.ingerir_fuente(cat.spark, cat, nombre, ola, id_corrida)
                    info.update(leidas=r["filas"], escritas=r["filas"],
                                detalle=f"{ola}: archivos nuevos={r['archivos_nuevos']} vistos={r['archivos_vistos']} "
                                        f"modificados_ignorados={r['archivos_modificados']}")

        with bit.paso("silver") as info:
            res = silver.construir(cat, id_corrida, etiqueta, forzar_total=forzar_total)
            info.update(leidas=sum(res.leidas.values()),
                        escritas=sum(v for k, v in res.metricas.items() if k.endswith("_transacciones_recalculadas")),
                        cuarentena=res.cuarentena,
                        detalle=f"{'total' if res.reproceso_total else 'incremental'} {res.metricas}")
        _bitacora_silver_por_fuente(cat, bit, id_corrida, res)
        gold.registrar_pendientes(cat, res.fechas_afectadas, id_corrida)
        ahora = _ahora()
        filas_q = [(id_corrida, etiqueta, f, regla, sev, int(n), ahora) for f, regla, sev, n in res.conteos_calidad]
        cat.escribir(cat.spark.createDataFrame(filas_q, ESQUEMA_CALIDAD), "control", "calidad_corridas", modo="append")

        with bit.paso("calidad_umbral") as info:
            info["detalle"] = str(verificar_umbrales(cat, id_corrida, res.leidas))

        with bit.paso("gold") as info:
            # Incluye fechas que quedaron pendientes de corridas anteriores bloqueadas o fallidas.
            fechas_gold = gold.pendientes(cat)
            publicadas_antes = alertas.foto_publicada(cat, fechas_gold)
            filas = gold.construir(cat, fechas_gold)
            gold.limpiar_pendientes(cat)
            info.update(escritas=filas.get("ventas_diarias_recalculadas"), detalle=str(filas))

        with bit.paso("alertas") as info:
            alertas.evaluar_corrida(ev, cat, fechas_gold, publicadas_antes, time.time() - t0, res.leidas)
            info.update(escritas=ev.guardar(), detalle=", ".join(f[1] for f in ev.filas) or "sin alertas")

        if exportar_resultados:
            bit.guardar()   # la bitacora de esta corrida tambien sale en el exporte
            with bit.paso("exportar") as info:
                out = exportar.exportar(cat)
                cal = (cat.leer("control", "calidad_corridas")
                       .select("ola", "fuente", "regla", "severidad", "registros_afectados", "id_corrida")
                       .orderBy("id_corrida", "fuente", "regla").drop("id_corrida"))
                out["calidad_por_corrida"] = exportar.a_csv(cal, f"{cat.cfg.resultados_dir}/calidad_por_corrida.csv")
                info.update(escritas=sum(out.values()), detalle=str(out))
    except CorridaBloqueada as e:
        ev.disparar("CORRIDA_BLOQUEADA_CALIDAD", str(e))
        ev.guardar()
        raise
    except Exception as e:
        ev.disparar("CORRIDA_FALLIDA", f"{type(e).__name__}: {str(e)[:500]}")
        try:
            ev.guardar()
        except Exception:
            log.exception("no se pudieron guardar las alertas")
        raise
    finally:
        bit.guardar()
    log.info("=== corrida %s terminada en %.1f s ===", id_corrida, time.time() - t0)
    return id_corrida


def _bitacora_silver_por_fuente(cat: Catalogo, bit: "Bitacora", id_corrida: str, res) -> None:
    """R3.4: filas leidas, escritas y en cuarentena por fuente en silver (ademas del total del paso)."""
    q = {r.fuente: r["count"] for r in cat.leer("control", "cuarentena")
         .where(F.col("id_corrida") == id_corrida).groupBy("fuente").count().collect()}
    escritas = {"co_transacciones_cdc": res.metricas.get("co_transacciones_recalculadas"),
                "mx_transacciones": res.metricas.get("mx_transacciones_recalculadas")}
    for fuente, leidas in res.leidas.items():
        bit.registrar("silver_fuente", fuente, leidas, escritas.get(fuente), q.get(fuente, 0),
                      detalle="escritas = transacciones recalculadas" if fuente in escritas else "snapshots CRM")


def olas_disponibles(cat: Catalogo) -> list:
    """Carpetas ola_* de la landing (disco local o volumen /Volumes; sin JVM, ver archivos.py)."""
    import os
    raiz = cat.cfg.landing_raiz
    return sorted(d for d in os.listdir(raiz) if d.startswith("ola_") and os.path.isdir(os.path.join(raiz, d)))


def ejecutar(cfg, olas=None, carga_completa=False, exportar_resultados=True, forzar_total=False, spark=None) -> list:
    """Punto de entrada programatico (lo usan main y las pruebas). Devuelve los id_corrida ejecutados.
    - olas=None: todas las olas de la landing, en orden.
    - carga_completa: todas las olas indicadas en UNA corrida (para comparar contra el incremental)."""
    with candado(cfg):
        spark = spark or obtener_spark(cfg)
        cat = Catalogo(spark, cfg)
        cat.preparar()
        modelo.crear_vistas(cat)
        olas = olas or olas_disponibles(cat)
        log.info("entorno=%s olas=%s carga_completa=%s", cfg.entorno, olas, carga_completa)
        if carga_completa:
            return [procesar(cat, olas, exportar_resultados, forzar_total)]
        return [procesar(cat, [o], exportar_resultados, forzar_total) for o in olas]


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Pipeline Pulso: procesa olas de la landing.")
    g = p.add_mutually_exclusive_group(required=True)
    g.add_argument("--ola", action="append", help="ola a procesar (repetible, una corrida por ola, en el orden dado)")
    g.add_argument("--todas", action="store_true", help="todas las olas de la landing, una corrida por ola, en orden")
    p.add_argument("--carga-completa", action="store_true",
                   help="procesar las olas indicadas (o todas) en UNA sola corrida")
    p.add_argument("--reproceso-total", action="store_true",
                   help="reconstruir silver y gold desde bronze en vez de aplicar solo lo nuevo")
    p.add_argument("--entorno", default=None, help="local | databricks (por defecto PULSO_ENV o local)")
    p.add_argument("--sin-exportar", action="store_true", help="no escribir CSV en resultados/")
    a = p.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s",
                        stream=sys.stdout)
    cfg = config.cargar(a.entorno)
    try:
        ejecutar(cfg, a.ola, a.carga_completa, not a.sin_exportar, a.reproceso_total)
    except CorridaBloqueada as e:
        log.error("CORRIDA BLOQUEADA: %s", e)
        return 2
    return 0


def cli() -> None:
    """Entry point del wheel (python_wheel_task de Databricks). Un codigo distinto de 0 (2 = corrida
    bloqueada por calidad) marca la tarea como fallida; con 0 no se llama a sys.exit."""
    codigo = main()
    if codigo:
        raise SystemExit(codigo)


if __name__ == "__main__":
    sys.exit(main())
