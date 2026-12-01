"""Listado de archivos de la landing con las API de archivos de Python.

Funciona igual en disco local (Docker) y en Databricks sobre volumenes de Unity Catalog (/Volumes/...).
No usa el FileSystem de Hadoop por la JVM: en computo serverless (Spark Connect) no hay sparkContext.
"""
import os
from dataclasses import dataclass
from typing import List

from pyspark.sql import SparkSession


@dataclass(frozen=True)
class Archivo:
    ruta: str        # ruta completa para leer con Spark
    relativa: str    # ruta desde la carpeta de la fuente: identidad estable del archivo
    tamano: int
    modificado_ms: int


def listar(spark: SparkSession, base: str, prefijo_fuente: str, sufijo: str) -> List[Archivo]:
    """Archivos bajo <base>/<prefijo_fuente> que terminan en `sufijo`, ordenados por ruta relativa.
    `spark` se conserva en la firma por compatibilidad con los llamadores."""
    raiz = f"{base.rstrip('/')}/{prefijo_fuente}"
    if not os.path.isdir(raiz):
        return []
    out = []
    for carpeta, dirs, nombres in os.walk(raiz):
        dirs.sort()
        for nombre in nombres:
            if not nombre.endswith(sufijo):
                continue
            ruta = os.path.join(carpeta, nombre).replace(os.sep, "/")
            st = os.stat(ruta)
            rel = ruta[ruta.index(prefijo_fuente):]
            out.append(Archivo(ruta, rel, st.st_size, int(st.st_mtime * 1000)))
    return sorted(out, key=lambda a: a.relativa)
