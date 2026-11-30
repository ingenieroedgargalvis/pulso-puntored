"""Modelo dimensional (estrella) para Finanzas y Comercial. Diagrama: docs/modelo_dimensional.md.

Hecho:  gold.fact_transacciones   grano = transaccion (estado vigente), particionado por fecha_negocio.
Dims:   gold.dim_fecha            fecha_key yyyyMMdd (calendario del periodo, con quincenas)
        gold.dim_pais             pais_key CO | MX (moneda, zona horaria)
        gold.dim_comercio         comercio_key '<pais>-<comercio_id>' (+ miembros inferidos sin CRM)
        gold.dim_producto         producto_key = producto_cod (+ DESCONOCIDO)
        gold.dim_canal            canal_key = canal homologado POS/APP/WEB/API (+ DESCONOCIDO)

Las dimensiones son pequenas y se reconstruyen en cada corrida; el hecho se reescribe solo en las fechas
afectadas (mismo mecanismo que gold.ventas_diarias).
"""
from typing import Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from pulso import scd2
from pulso.tablas import Catalogo

NOMBRES_DIA = ["lunes", "martes", "miercoles", "jueves", "viernes", "sabado", "domingo"]
NOMBRES_MES = ["enero", "febrero", "marzo", "abril", "mayo", "junio", "julio", "agosto",
               "septiembre", "octubre", "noviembre", "diciembre"]


def dim_fecha(cat: Catalogo) -> DataFrame:
    t = cat.leer("silver", "transacciones")
    lim = t.agg(F.min("fecha_negocio").alias("i"), F.max("fecha_negocio").alias("f")).collect()[0]
    base = cat.spark.sql(f"SELECT explode(sequence(DATE'{lim.i}', DATE'{lim.f}', INTERVAL 1 DAY)) AS fecha")
    dow = (F.dayofweek("fecha") + 5) % 7 + 1                        # 1 = lunes ... 7 = domingo
    ultimo = F.last_day("fecha")
    return base.select(
        F.date_format("fecha", "yyyyMMdd").cast("int").alias("fecha_key"),
        "fecha",
        F.year("fecha").alias("anio"),
        F.quarter("fecha").alias("trimestre"),
        F.month("fecha").alias("mes"),
        F.element_at(F.array(*[F.lit(m) for m in NOMBRES_MES]), F.month("fecha")).alias("nombre_mes"),
        F.date_format("fecha", "yyyy-MM").alias("anio_mes"),
        F.dayofmonth("fecha").alias("dia"),
        dow.alias("dia_semana"),
        F.element_at(F.array(*[F.lit(d) for d in NOMBRES_DIA]), dow).alias("nombre_dia"),
        (dow >= 6).alias("es_fin_de_semana"),
        F.weekofyear("fecha").alias("semana_iso"),
        # Quincena: dias de pago (15 y ultimo del mes), con picos de volumen x4 segun el caso.
        ((F.dayofmonth("fecha") == 15) | (F.col("fecha") == ultimo)).alias("es_dia_quincena"),
    )


def dim_pais(cat: Catalogo) -> DataFrame:
    h = cat.cfg.homologaciones
    nombres = h.get("paises", {"CO": "Colombia", "MX": "Mexico"})
    filas = [(p, nombres.get(p, p), h["moneda"][p], h["zona_horaria"][p]) for p in sorted(h["moneda"])]
    esquema = T.StructType([T.StructField(c, T.StringType()) for c in ("pais_key", "nombre", "moneda", "zona_horaria")])
    return cat.spark.createDataFrame(filas, esquema)


def dim_producto(cat: Catalogo) -> DataFrame:
    p = cat.leer("silver", "productos").select(
        F.col("producto_cod").alias("producto_key"), "pais", "sku_origen", "nombre", "linea_negocio_origen",
        "linea_negocio_corporativa", "categoria", "comision_tipo", "comision_valor", "monto_min", "monto_max",
        "activo", "vigente_desde", "vigente_hasta")
    desconocido = cat.spark.createDataFrame([("DESCONOCIDO", "Producto no identificado en el catalogo")],
                                            "producto_key string, nombre string")
    return p.unionByName(desconocido, allowMissingColumns=True)


def dim_canal(cat: Catalogo) -> DataFrame:
    c = (cat.leer("silver", "canales").groupBy(F.col("canal").alias("canal_key"))
         .agg(F.min("descripcion").alias("descripcion"),
              F.array_sort(F.collect_set(F.concat_ws(":", "pais", "codigo_origen"))).alias("codigos_origen")))
    desconocido = cat.spark.createDataFrame([("DESCONOCIDO", "Canal sin homologar")], "canal_key string, descripcion string")
    return c.unionByName(desconocido, allowMissingColumns=True)


def dim_comercio(cat: Catalogo) -> DataFrame:
    """SCD tipo 2 (ver pulso/scd2.py): una fila por version, llave sustituta comercio_sk y llave duradera
    comercio_key. Comercios sin CRM entran como miembros inferidos (es_inferido)."""
    return scd2.dimension(cat.leer("silver", "comercios_snapshot"), cat.leer("silver", "transacciones"))


DIMENSIONES = {"dim_fecha": dim_fecha, "dim_pais": dim_pais, "dim_producto": dim_producto,
               "dim_canal": dim_canal, "dim_comercio": dim_comercio}


def construir(cat: Catalogo, fechas: Optional[list] = None) -> dict:
    from pulso import gold   # import diferido: gold importa este modulo
    filas = {}
    for nombre, fn in DIMENSIONES.items():
        cat.escribir(fn(cat), "gold", nombre)
        filas[nombre] = cat.leer("gold", nombre).count()
    filas["fact_transacciones_recalculadas"] = gold.escribir_por_fechas(
        cat, gold.sql(cat, "gold_fact_transacciones"), "fact_transacciones", fechas, particion="fecha_negocio")
    crear_vistas(cat)
    return filas


def crear_vistas(cat: Catalogo) -> None:
    """Vistas de consumo (en Databricks quedan persistidas en Unity Catalog; en local viven en la sesion y se
    recrean al preparar el catalogo). No fallan si las tablas aun no existen."""
    from pulso import gold
    if cat.existe("gold", "fact_transacciones") and cat.existe("gold", "dim_comercio"):
        texto = (gold.SQL_DIR / "gold_v_fact_comercio.sql").read_text(encoding="utf-8")
        cat.spark.sql(texto.format(**cat.sql_vars()))
