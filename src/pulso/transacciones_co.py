"""Colombia: eventos CDC (Debezium) -> estado vigente por transaccion -> esquema comun.

Estado vigente (DECISIONES.md D-04):
- Se ignoran tombstones (value = null): son la senal de compactacion de Kafka que acompana a cada borrado.
- Duplicados de entrega (mismo trx_id y mismo source.lsn) se colapsan.
- El orden de los cambios es source.lsn (posicion en el WAL de PostgreSQL): es el unico orden total y
  monotono de la base origen. kafka_ts/offset reflejan el orden de llegada a Kafka (y offset solo es
  comparable dentro de una particion); updated_at tiene empates de segundo.
- Si el ultimo evento es un borrado (op = d), la transaccion queda con eliminada = true y los atributos
  de su ultimo estado conocido.
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from pulso.config import Config
from pulso.normalizar import decimal_texto, hash_pii, homologar

AFTER = T.StructType([
    T.StructField("trx_id", T.LongType()),
    T.StructField("comercio_id", T.LongType()),
    T.StructField("producto_cod", T.StringType()),
    T.StructField("canal_cod", T.StringType()),
    T.StructField("valor", T.StringType()),
    T.StructField("comision", T.StringType()),
    T.StructField("moneda", T.StringType()),
    T.StructField("estado", T.StringType()),
    T.StructField("codigo_respuesta", T.StringType()),
    T.StructField("referencia", T.StringType()),
    T.StructField("documento_cliente", T.StringType()),
    T.StructField("fecha_trx", T.StringType()),
    T.StructField("created_at", T.LongType()),
    T.StructField("updated_at", T.LongType()),
])

MENSAJE = T.StructType([
    T.StructField("key", T.StructType([T.StructField("trx_id", T.LongType())])),
    T.StructField("value", T.StructType([
        T.StructField("before", T.StructType([T.StructField("trx_id", T.LongType())])),
        T.StructField("after", AFTER),
        T.StructField("source", T.StructType([
            T.StructField("lsn", T.LongType()),
            T.StructField("ts_ms", T.LongType()),
            T.StructField("txId", T.LongType()),
        ])),
        T.StructField("op", T.StringType()),
        T.StructField("ts_ms", T.LongType()),
    ])),
    T.StructField("topic", T.StringType()),
    T.StructField("partition", T.IntegerType()),
    T.StructField("offset", T.LongType()),
    T.StructField("kafka_ts", T.LongType()),
])


def eventos(bronze: DataFrame) -> DataFrame:
    """Una fila por linea CDC con los campos tipados. trx_id NULL = linea ilegible (regla CO_EVENTO_ILEGIBLE)."""
    m = F.from_json(F.col("linea"), MENSAJE)
    return bronze.select(
        F.coalesce(m["key"]["trx_id"], m["value"]["after"]["trx_id"], m["value"]["before"]["trx_id"]).alias("trx_id"),
        m["value"]["op"].alias("op"),
        m["value"]["source"]["lsn"].alias("lsn"),
        m["kafka_ts"].alias("kafka_ts"),
        m["partition"].alias("particion_kafka"),
        m["offset"].alias("offset_kafka"),
        m["value"].isNull().alias("es_tombstone"),
        m["value"]["after"].alias("after"),
        "linea", "_hash_linea", "_archivo", "_fecha_carga", "_ola", "_id_corrida",
    )


COLUMNAS_EVENTO = ["trx_id", "lsn", "op", "kafka_ts", "particion_kafka", "offset_kafka", "after",
                   "_hash_linea", "_archivo", "_fecha_carga", "_ola"]


def eventos_unicos(ev: DataFrame) -> DataFrame:
    """Cambios reales: sin tombstones y una fila por (trx_id, lsn). Entre duplicados de entrega se queda
    la copia que llego primero (fecha de carga, archivo): asi el resultado no depende de en que corrida
    se procese cada archivo."""
    w = Window.partitionBy("trx_id", "lsn").orderBy("_fecha_carga", "_archivo", "_hash_linea")
    return (ev.where(~F.col("es_tombstone") & F.col("lsn").isNotNull())
              .withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
              .select(*COLUMNAS_EVENTO))


def estado_vigente(cambios: DataFrame) -> DataFrame:
    """Una fila por trx_id con el ultimo estado conocido (por lsn) y la bandera eliminada.
    `cambios` = eventos unicos (eventos_unicos o silver.co_eventos) de las transacciones a recalcular."""
    por_lsn = Window.partitionBy("trx_id").orderBy(F.col("lsn").desc())
    ultimo = (cambios.withColumn("_rn", F.row_number().over(por_lsn)).where("_rn = 1")
              .select("trx_id", F.col("op").alias("op_ultimo"), F.col("lsn").alias("lsn_ultimo"),
                      F.col("_ola").alias("_ola_ultimo_cambio"), F.col("_archivo").alias("_archivo_ultimo_cambio")))
    con_estado = cambios.where(F.col("op") != "d")
    ultimo_estado = (con_estado.withColumn("_rn", F.row_number().over(por_lsn)).where("_rn = 1")
                     .select("trx_id", "after"))
    n = cambios.groupBy("trx_id").agg(F.count("*").alias("n_eventos"))
    # inner join: una trx que solo tiene borrado (sin estado previo conocido) no tiene atributos que publicar.
    return (ultimo.join(ultimo_estado, "trx_id").join(n, "trx_id")
            .withColumn("eliminada", F.col("op_ultimo") == "d"))


def conformar(vig: DataFrame, cfg: Config) -> DataFrame:
    """Esquema comun (sin enriquecer con catalogos): ver silver.ESQUEMA_COMUN."""
    a = F.col("after")
    local = F.to_timestamp(a["fecha_trx"], "yyyyMMddHHmmss")
    return vig.select(
        F.concat(F.lit("CO-"), F.col("trx_id").cast("string")).alias("transaccion_id"),
        F.lit("CO").alias("pais"),
        F.col("trx_id").cast("string").alias("id_origen"),
        a["comercio_id"].alias("comercio_id"),
        F.trim(a["producto_cod"]).alias("producto_cod"),
        F.lit(None).cast("string").alias("sku_origen"),
        F.upper(F.trim(a["canal_cod"])).alias("canal_origen"),
        F.upper(F.trim(a["moneda"])).alias("moneda"),
        decimal_texto(a["valor"]).alias("valor"),
        decimal_texto(a["comision"]).alias("comision_origen"),
        a["estado"].alias("estado_origen"),
        homologar(F.upper(F.trim(a["estado"])), cfg.homologaciones["estados"]["CO"]).alias("estado"),
        a["codigo_respuesta"].alias("codigo_respuesta"),
        local.alias("fecha_hora_local"),
        F.to_date(local).alias("fecha_negocio"),
        F.timestamp_micros(a["created_at"]).alias("fecha_hora_utc"),
        F.timestamp_micros(a["updated_at"]).alias("actualizado_utc"),
        hash_pii(a["referencia"]).alias("referencia_hash"),
        hash_pii(a["documento_cliente"]).alias("documento_cliente_hash"),
        F.col("eliminada"),
        F.col("lsn_ultimo").alias("orden_cambio"),
        F.col("n_eventos").cast("int").alias("n_versiones_origen"),
        "_ola_ultimo_cambio", "_archivo_ultimo_cambio",
    )
