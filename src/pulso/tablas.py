"""Acceso a tablas independiente del entorno.

El codigo siempre se refiere a una tabla como (capa, nombre). El nombre fisico sale de la config:
- local:      <esquema>.<tabla> registrada como tabla Delta externa en <storage_root>/<capa>/<tabla>
              (el catalogo local es en memoria, asi que en cada sesion se re-registran las tablas).
- Databricks: <catalogo>.<esquema>.<tabla> administrada por Unity Catalog.
"""
import os

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession

from pulso.config import Config


class Catalogo:
    def __init__(self, spark: SparkSession, cfg: Config):
        self.spark = spark
        self.cfg = cfg

    # ------------------------------------------------------------------ nombres
    def nombre(self, capa: str, tabla: str) -> str:
        return f"{self.cfg.esquemas[capa]}.{tabla}"

    def ruta(self, capa: str, tabla: str):
        return f"{self.cfg.storage_root}/{capa}/{tabla}" if self.cfg.es_local else None

    def sql_vars(self) -> dict:
        """Variables para las consultas SQL: {bronze}, {silver}, {gold}, {control}."""
        return dict(self.cfg.esquemas)

    # ------------------------------------------------------------------ sesion
    def preparar(self) -> None:
        """Crea esquemas y, en local, registra las tablas Delta que ya existen en disco."""
        for capa, esquema in self.cfg.esquemas.items():
            self.spark.sql(f"CREATE SCHEMA IF NOT EXISTS {esquema}")
            if not self.cfg.es_local:
                continue
            base = f"{self.cfg.storage_root}/{capa}"
            if not os.path.isdir(base):
                continue
            for t in sorted(os.listdir(base)):
                if os.path.isdir(os.path.join(base, t, "_delta_log")):
                    self.spark.sql(
                        f"CREATE TABLE IF NOT EXISTS {esquema}.{t} USING DELTA LOCATION '{base}/{t}'"
                    )

    # ------------------------------------------------------------------ IO
    def existe(self, capa: str, tabla: str) -> bool:
        return self.spark.catalog.tableExists(self.nombre(capa, tabla))

    def leer(self, capa: str, tabla: str) -> DataFrame:
        return self.spark.table(self.nombre(capa, tabla))

    def delta(self, capa: str, tabla: str) -> DeltaTable:
        return DeltaTable.forName(self.spark, self.nombre(capa, tabla))

    def escribir(self, df: DataFrame, capa: str, tabla: str, modo: str = "overwrite",
                 particion=None, replace_where: str = None, merge_schema: bool = False) -> None:
        w = df.write.format("delta").mode(modo)
        if modo == "overwrite" and replace_where is None:
            w = w.option("overwriteSchema", "true")
        if merge_schema:
            w = w.option("mergeSchema", "true")
        if replace_where:
            w = w.option("replaceWhere", replace_where)
        if particion:
            w = w.partitionBy(*([particion] if isinstance(particion, str) else particion))
        ruta = self.ruta(capa, tabla)
        if ruta:
            w = w.option("path", ruta)
        w.saveAsTable(self.nombre(capa, tabla))
