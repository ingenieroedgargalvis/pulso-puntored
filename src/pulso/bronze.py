"""Ingesta a bronze: fiel a la fuente + metadatos de ingesta, incremental por archivo.

Decisiones (DECISIONES.md D-02, D-03):
- Las transacciones (CDC y CSV de MX) se guardan como LINEA DE TEXTO CRUDA. Asi bronze no depende de que
  el archivo sea parseable (BOM, trailer TRL, formatos que cambian) y permite reconstruir todo lo de abajo.
- CRM y catalogos se guardan con sus columnas originales, todo como texto (sin inferir tipos).
- Unidad de incrementalidad = archivo. control.archivos_ingestados registra cada archivo cargado;
  un archivo ya registrado no se vuelve a cargar. Antes de anexar se borran las filas de esos mismos
  archivos, por si una corrida anterior fallo entre la escritura de bronze y la del control (idempotencia).
"""
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Dict, List

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from pulso.archivos import Archivo, listar
from pulso.tablas import Catalogo

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class Fuente:
    tabla: str          # tabla bronze
    prefijo: str        # carpeta dentro de la landing
    sufijo: str
    formato: str        # texto | csv | json
    particion: str = None


FUENTES: Dict[str, Fuente] = {
    "co_transacciones_cdc": Fuente("co_transacciones_cdc", "co/core_transacciones_cdc", ".jsonl", "texto", "_fecha_carga"),
    "mx_transacciones": Fuente("mx_transacciones", "mx/plataforma_transacciones", ".csv", "texto", "_fecha_carga"),
    "crm_comercios": Fuente("crm_comercios", "crm/comercios", ".csv", "csv", "_fecha_carga"),
    "cat_productos": Fuente("cat_productos", "catalogos/productos", ".json", "json"),
    "cat_canales": Fuente("cat_canales", "catalogos/canales", ".csv", "csv"),
    "cat_taxonomia": Fuente("cat_taxonomia", "catalogos/taxonomia", ".csv", "csv"),
}

CONTROL_ARCHIVOS = "archivos_ingestados"

ESQUEMA_CONTROL = T.StructType([
    T.StructField("fuente", T.StringType()),
    T.StructField("archivo", T.StringType()),
    T.StructField("ola", T.StringType()),
    T.StructField("tamano_bytes", T.LongType()),
    T.StructField("modificado_ms", T.LongType()),
    T.StructField("filas", T.LongType()),
    T.StructField("id_corrida", T.StringType()),
    T.StructField("ingestado_en", T.TimestampType()),
])


def _leer(spark: SparkSession, fuente: Fuente, rutas: List[str]) -> DataFrame:
    # recursiveFileLookup desactiva la inferencia de particiones desde la ruta (fecha_carga=, version=):
    # la fecha de carga se extrae explicitamente y 'version' chocaria con el campo del JSON.
    # _metadata es una columna oculta: se selecciona explicita antes de cualquier transformacion.
    lector = spark.read.option("recursiveFileLookup", "true")
    if fuente.formato == "texto":
        df = lector.text(rutas).select(F.col("value").alias("linea"), "_metadata")
    elif fuente.formato == "csv":
        raw = (lector.option("header", True).option("inferSchema", False)
               .option("encoding", "UTF-8").csv(rutas))
        df = raw.select("*", "_metadata")
    elif fuente.formato == "json":
        raw = lector.option("multiLine", True).option("primitivesAsString", True).json(rutas)
        df = (raw.select("*", "_metadata", F.explode("productos").alias("p")).drop("productos")
              .select("*", "p.*").drop("p"))
    else:
        raise ValueError(f"formato desconocido: {fuente.formato}")
    # Ruta relativa a la fuente: identidad estable del archivo, igual en local y en S3.
    ruta = F.expr("url_decode(_metadata.file_path)")
    return df.select(
        "*",
        F.regexp_extract(ruta, rf"({fuente.prefijo}/.*)$", 1).alias("_archivo"),
        F.regexp_extract(ruta, r"(?:fecha_carga|snapshot_fecha|version)=([0-9-]+)", 1).alias("_fecha_carga"),
    ).drop("_metadata")


def ingerir_fuente(spark: SparkSession, cat: Catalogo, nombre: str, ola: str, id_corrida: str) -> dict:
    fuente = FUENTES[nombre]
    archivos = listar(spark, cat.cfg.landing(ola), fuente.prefijo, fuente.sufijo)
    previos = {}
    if cat.existe("control", CONTROL_ARCHIVOS):
        for r in (cat.leer("control", CONTROL_ARCHIVOS).where(F.col("fuente") == nombre)
                  .select("archivo", "tamano_bytes").collect()):
            previos[r.archivo] = r.tamano_bytes
    modificados = [a.relativa for a in archivos if a.relativa in previos and previos[a.relativa] != a.tamano]
    if modificados:
        log.warning("%s: %d archivos ya ingeridos cambiaron de tamano y NO se reprocesan: %s",
                    nombre, len(modificados), modificados[:5])
    nuevos: List[Archivo] = [a for a in archivos if a.relativa not in previos]
    resumen = {"fuente": nombre, "ola": ola, "archivos_vistos": len(archivos),
               "archivos_nuevos": len(nuevos), "archivos_modificados": len(modificados), "filas": 0}
    if not nuevos:
        log.info("%s: sin archivos nuevos en %s", nombre, ola)
        return resumen

    ahora = datetime.now(timezone.utc).replace(tzinfo=None)
    df = (_leer(spark, fuente, [a.ruta for a in nuevos])
          .withColumn("_ola", F.lit(ola))
          .withColumn("_id_corrida", F.lit(id_corrida))
          .withColumn("_ingestado_en", F.lit(ahora).cast("timestamp")))
    if fuente.formato == "texto":
        df = df.withColumn("_hash_linea", F.sha2(F.col("linea"), 256))

    if cat.existe("bronze", fuente.tabla):
        lista = ", ".join("'" + a.relativa.replace("'", "''") + "'" for a in nuevos)
        cat.delta("bronze", fuente.tabla).delete(f"_archivo IN ({lista})")
    cat.escribir(df, "bronze", fuente.tabla, modo="append", particion=fuente.particion, merge_schema=True)

    # Solo los archivos de esta llamada: en una carga completa varias olas comparten id_corrida.
    filas = {r["_archivo"]: r["count"] for r in
             cat.leer("bronze", fuente.tabla).where(F.col("_id_corrida") == id_corrida)
             .where(F.col("_archivo").isin([a.relativa for a in nuevos]))
             .groupBy("_archivo").count().collect()}
    control = spark.createDataFrame(
        [(nombre, a.relativa, ola, a.tamano, a.modificado_ms, int(filas.get(a.relativa, 0)), id_corrida, ahora)
         for a in nuevos], ESQUEMA_CONTROL)
    cat.escribir(control, "control", CONTROL_ARCHIVOS, modo="append")
    resumen["filas"] = int(sum(filas.values()))
    log.info("%s: %d archivos nuevos, %d filas", nombre, len(nuevos), resumen["filas"])
    return resumen


def ingerir_ola(spark: SparkSession, cat: Catalogo, ola: str, id_corrida: str) -> List[dict]:
    return [ingerir_fuente(spark, cat, n, ola, id_corrida) for n in FUENTES]
