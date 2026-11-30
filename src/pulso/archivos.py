"""Listado de archivos de la landing usando el FileSystem de Hadoop (funciona igual en disco local y en S3)."""
from dataclasses import dataclass
from typing import List

from pyspark.sql import SparkSession


@dataclass(frozen=True)
class Archivo:
    ruta: str        # ruta completa tal como la entrega el FileSystem
    relativa: str    # ruta desde la carpeta de la fuente: identidad estable del archivo
    tamano: int
    modificado_ms: int


def listar(spark: SparkSession, base: str, prefijo_fuente: str, sufijo: str) -> List[Archivo]:
    """Archivos bajo <base>/<prefijo_fuente> que terminan en `sufijo`, ordenados por ruta."""
    jvm = spark.sparkContext._jvm
    hconf = spark.sparkContext._jsc.hadoopConfiguration()
    raiz = jvm.org.apache.hadoop.fs.Path(f"{base.rstrip('/')}/{prefijo_fuente}")
    fs = raiz.getFileSystem(hconf)
    if not fs.exists(raiz):
        return []
    it = fs.listFiles(raiz, True)
    out = []
    while it.hasNext():
        st = it.next()
        ruta = st.getPath().toString()
        if not ruta.endswith(sufijo):
            continue
        rel = ruta[ruta.index(prefijo_fuente):]
        out.append(Archivo(ruta, rel, st.getLen(), st.getModificationTime()))
    return sorted(out, key=lambda a: a.relativa)
