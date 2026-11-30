"""Mexico: lineas crudas del CSV -> registros -> estado vigente -> esquema comun.

- El CSV se parsea desde la linea cruda de bronze: asi se controla el BOM, el trailer TRL y lineas
  mal formadas sin depender del lector CSV (DECISIONES.md D-03).
- Cada archivo trae el estado de las operaciones de un dia al momento de la extraccion. Si una
  operacion aparece mas de una vez, vale la de FECHA_ACT mas reciente (y luego el archivo mas reciente).
- El SKU se resuelve contra el catalogo por vigencia a la fecha de la transaccion (SKU 400203 tiene
  dos productos: uno vencido en 2025-02-28).
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from pulso.config import Config
from pulso.normalizar import decimal_texto, hash_pii, homologar, hora_local_mx

COLUMNAS = ["ID_OPERACION", "FOLIO", "ID_COMERCIO", "SKU", "CANAL", "MONTO", "COMISION",
            "ESTATUS", "FECHA_HORA", "FECHA_ACT", "REFERENCIA"]
ENCABEZADO = ";".join(COLUMNAS)


def _clasificar(bronze: DataFrame) -> DataFrame:
    linea = F.regexp_replace(F.col("linea"), "^\ufeff", "")
    return (bronze.withColumn("linea_limpia", F.regexp_replace(linea, r"\r$", ""))
            .withColumn("tipo_registro",
                        F.when(F.trim("linea_limpia") == "", "VACIA")
                         .when(F.col("linea_limpia").startswith("ID_OPERACION"), "ENCABEZADO")
                         .when(F.col("linea_limpia").startswith("TRL;"), "TRL")
                         .otherwise("DATO")))


def lineas(bronze: DataFrame) -> DataFrame:
    """Lineas de datos con sus 11 campos crudos + n_campos + encabezado_ok del archivo."""
    c = _clasificar(bronze)
    enc = (c.where(F.col("tipo_registro") == "ENCABEZADO")
           .groupBy("_archivo").agg(F.max(F.trim("linea_limpia") == ENCABEZADO).alias("encabezado_ok")))
    campos = F.split(F.col("linea_limpia"), ";", -1)
    datos = (c.where(F.col("tipo_registro") == "DATO")
             .withColumn("_campos", campos)
             .withColumn("n_campos", F.size("_campos")))
    for i, nombre in enumerate(COLUMNAS):
        datos = datos.withColumn(nombre, F.when(F.col("n_campos") > i, F.col("_campos")[i]))
    return (datos.drop("_campos")
            .join(enc, "_archivo", "left")
            .withColumn("encabezado_ok", F.coalesce("encabezado_ok", F.lit(False))))


def archivos(bronze: DataFrame) -> DataFrame:
    """Un registro por archivo con lo cargado vs el registro de control TRL;conteo;suma_monto."""
    c = _clasificar(bronze)
    campos = F.split(F.col("linea_limpia"), ";", -1)
    datos = (c.where(F.col("tipo_registro") == "DATO")
             .withColumn("_monto", decimal_texto(F.when(F.size(campos) > 5, campos[5])))
             .groupBy("_archivo").agg(F.count("*").alias("filas_cargadas"),
                                      F.coalesce(F.sum("_monto"), F.lit(0)).cast("decimal(18,2)").alias("suma_cargada")))
    trl = (c.where(F.col("tipo_registro") == "TRL")
           .withColumn("_t", F.split(F.col("linea_limpia"), ";", -1))
           .groupBy("_archivo").agg(F.max(F.col("_t")[1].cast("long")).alias("trl_conteo"),
                                    F.max(decimal_texto(F.col("_t")[2])).alias("trl_suma")))
    enc = (c.where(F.col("tipo_registro") == "ENCABEZADO")
           .groupBy("_archivo").agg(F.max(F.trim("linea_limpia") == ENCABEZADO).alias("encabezado_ok")))
    meta = c.groupBy("_archivo").agg(F.first("_fecha_carga").alias("fecha_carga"), F.first("_ola").alias("_ola"))
    return (meta.join(datos, "_archivo", "left").join(trl, "_archivo", "left").join(enc, "_archivo", "left")
            .select(
                F.col("_archivo").alias("archivo"),
                F.to_date(F.regexp_extract("_archivo", r"trx_mx_(\d{8})", 1), "yyyyMMdd").alias("dia_operacion"),
                F.to_date("fecha_carga").alias("fecha_carga"),
                "_ola",
                F.coalesce("filas_cargadas", F.lit(0)).alias("filas_cargadas"),
                F.coalesce("suma_cargada", F.lit(0).cast("decimal(18,2)")).alias("suma_cargada"),
                "trl_conteo", "trl_suma",
                F.coalesce("encabezado_ok", F.lit(False)).alias("encabezado_ok")))


def registros(lin: DataFrame, cfg: Config) -> DataFrame:
    """Campos tipados y normalizados (todavia puede haber varias filas por operacion)."""
    zona = cfg.homologaciones["zona_horaria"]["MX"]
    local = hora_local_mx(F.col("FECHA_HORA"), zona)
    act = hora_local_mx(F.col("FECHA_ACT"), zona)
    return lin.select(
        F.trim("ID_OPERACION").alias("id_origen"),
        F.trim("FOLIO").alias("folio"),
        F.regexp_extract(F.upper(F.trim("ID_COMERCIO")), r"(\d+)$", 1).cast("bigint").alias("comercio_id"),
        F.trim("SKU").alias("sku_origen"),
        F.upper(F.trim("CANAL")).alias("canal_origen"),
        decimal_texto(F.col("MONTO")).alias("valor"),
        decimal_texto(F.col("COMISION")).alias("comision_origen"),
        F.col("ESTATUS").alias("estado_origen"),
        homologar(F.upper(F.trim("ESTATUS")), cfg.homologaciones["estados"]["MX"]).alias("estado"),
        local.alias("fecha_hora_local"),
        F.to_date(local).alias("fecha_negocio"),
        F.to_utc_timestamp(local, zona).alias("fecha_hora_utc"),
        F.to_utc_timestamp(act, zona).alias("actualizado_utc"),
        hash_pii(F.col("REFERENCIA")).alias("referencia_hash"),
        "_hash_linea", "_archivo", "_fecha_carga", "_ola",
    )


def estado_vigente(reg: DataFrame) -> DataFrame:
    w = Window.partitionBy("id_origen").orderBy(F.col("actualizado_utc").desc_nulls_last(),
                                                F.col("_fecha_carga").desc(), F.col("_archivo").desc(),
                                                F.col("_hash_linea"))
    n = reg.groupBy("id_origen").agg(F.count("*").cast("int").alias("n_versiones_origen"))
    return reg.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn").join(n, "id_origen")


def conformar(vig: DataFrame, productos: DataFrame) -> DataFrame:
    """Esquema comun. Resuelve producto_cod por SKU + vigencia (si hay varios vigentes, el activo)."""
    p = productos.where(F.col("pais") == "MX").select(
        "producto_cod", F.col("sku_origen").alias("_sku"), "activo", "vigente_desde", "vigente_hasta")
    cand = vig.join(p, (vig.sku_origen == p._sku)
                    & (vig.fecha_negocio >= F.coalesce(p.vigente_desde, F.lit("1900-01-01").cast("date")))
                    & (vig.fecha_negocio <= F.coalesce(p.vigente_hasta, F.lit("9999-12-31").cast("date"))), "left")
    w = Window.partitionBy("id_origen").orderBy(F.col("activo").desc_nulls_last(), F.col("producto_cod"))
    res = cand.withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
    return res.select(
        F.concat(F.lit("MX-"), F.col("id_origen")).alias("transaccion_id"),
        F.lit("MX").alias("pais"),
        "id_origen", "comercio_id", "producto_cod", "sku_origen", "canal_origen",
        F.lit("MXN").alias("moneda"),
        "valor", "comision_origen", "estado_origen", "estado",
        F.lit(None).cast("string").alias("codigo_respuesta"),
        "fecha_hora_local", "fecha_negocio", "fecha_hora_utc", "actualizado_utc",
        "referencia_hash",
        F.lit(None).cast("string").alias("documento_cliente_hash"),
        F.lit(False).alias("eliminada"),
        F.unix_micros("actualizado_utc").alias("orden_cambio"),
        "n_versiones_origen",
        F.col("_ola").alias("_ola_ultimo_cambio"),
        F.col("_archivo").alias("_archivo_ultimo_cambio"),
    )
