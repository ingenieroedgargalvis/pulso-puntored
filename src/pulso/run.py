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

from pulso import bronze, config, exportar, gold, silver
from pulso.spark import obtener_spark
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


def verificar_umbrales(cat: Catalogo) -> list:
    """Porcentaje de registros en cuarentena por fuente frente a lo que hay en bronze."""
    umbral = float(cat.cfg.umbrales.get("cuarentena_max_pct", 100))
    q = {r["fuente"]: r["count"] for r in cat.leer("control", "cuarentena").groupBy("fuente").count().collect()}
    hallazgos = []
    for fuente in ("co_transacciones_cdc", "mx_transacciones"):
        total = cat.leer("bronze", fuente).count()
        pct = 100.0 * q.get(fuente, 0) / total if total else 0.0
        hallazgos.append((fuente, q.get(fuente, 0), total, round(pct, 3)))
        if pct > umbral:
            raise CorridaBloqueada(f"{fuente}: {pct:.2f}% en cuarentena supera el umbral de {umbral}%")
    return hallazgos


def procesar_ola(cat: Catalogo, ola: str, exportar_resultados: bool = True) -> str:
    id_corrida = f"{ola}-{_ahora():%Y%m%dT%H%M%S}"
    bit = Bitacora(cat, id_corrida, ola)
    log.info("=== corrida %s ===", id_corrida)
    t0 = time.time()
    cat.spark.catalog.clearCache()   # cada ola parte sin DataFrames cacheados de la anterior
    try:
        for nombre in bronze.FUENTES:
            with bit.paso("bronze", nombre) as info:
                r = bronze.ingerir_fuente(cat.spark, cat, nombre, ola, id_corrida)
                info.update(leidas=r["filas"], escritas=r["filas"],
                            detalle=f"archivos nuevos={r['archivos_nuevos']} vistos={r['archivos_vistos']} "
                                    f"modificados_ignorados={r['archivos_modificados']}")

        with bit.paso("silver") as info:
            res = silver.construir(cat, id_corrida, ola)
            info.update(escritas=cat.leer("silver", "transacciones").count(),
                        cuarentena=cat.leer("control", "cuarentena").count(),
                        detalle=str(res.metricas))
        ahora = _ahora()
        filas_q = [(id_corrida, ola, f, regla, sev, int(n), ahora) for f, regla, sev, n in res.conteos_calidad]
        cat.escribir(cat.spark.createDataFrame(filas_q, ESQUEMA_CALIDAD), "control", "calidad_corridas", modo="append")

        with bit.paso("calidad_umbral") as info:
            info["detalle"] = str(verificar_umbrales(cat))

        with bit.paso("gold") as info:
            filas = gold.construir(cat)
            info.update(escritas=sum(filas.values()), detalle=str(filas))

        if exportar_resultados:
            with bit.paso("exportar") as info:
                out = exportar.exportar(cat)
                cal = (cat.leer("control", "calidad_corridas")
                       .select("ola", "fuente", "regla", "severidad", "registros_afectados", "id_corrida")
                       .orderBy("id_corrida", "fuente", "regla").drop("id_corrida"))
                out["calidad_por_corrida"] = exportar.a_csv(cal, f"{cat.cfg.resultados_dir}/calidad_por_corrida.csv")
                info.update(escritas=sum(out.values()), detalle=str(out))
    finally:
        bit.guardar()
    log.info("=== corrida %s terminada en %.1f s ===", id_corrida, time.time() - t0)
    return id_corrida


def olas_disponibles(cat: Catalogo) -> list:
    jvm = cat.spark.sparkContext._jvm
    raiz = jvm.org.apache.hadoop.fs.Path(cat.cfg.landing_raiz)
    fs = raiz.getFileSystem(cat.spark.sparkContext._jsc.hadoopConfiguration())
    return sorted(s.getPath().getName() for s in fs.listStatus(raiz)
                  if s.isDirectory() and s.getPath().getName().startswith("ola_"))


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Pipeline Pulso: procesa olas de la landing.")
    g = p.add_mutually_exclusive_group(required=True)
    g.add_argument("--ola", action="append", help="ola a procesar (repetible, se procesan en el orden dado)")
    g.add_argument("--todas", action="store_true", help="todas las olas de la landing, en orden")
    p.add_argument("--entorno", default=None, help="local | databricks (por defecto PULSO_ENV o local)")
    p.add_argument("--sin-exportar", action="store_true", help="no escribir CSV en resultados/")
    a = p.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s",
                        stream=sys.stdout)
    cfg = config.cargar(a.entorno)
    try:
        with candado(cfg):
            spark = obtener_spark(cfg)
            cat = Catalogo(spark, cfg)
            cat.preparar()
            olas = a.ola or olas_disponibles(cat)
            log.info("entorno=%s olas=%s", cfg.entorno, olas)
            for ola in olas:
                procesar_ola(cat, ola, exportar_resultados=not a.sin_exportar)
    except CorridaBloqueada as e:
        log.error("CORRIDA BLOQUEADA: %s", e)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
