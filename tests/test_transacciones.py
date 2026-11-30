"""Parseo, homologacion y estado vigente por pais (funciones puras sobre DataFrames pequenos)."""
import hashlib
from decimal import Decimal

from pyspark.sql import functions as F

from landing_sintetica import MX_ENC, PRODUCTOS, _mx, evento, tombstone
from pulso import catalogos, comercios, transacciones_co, transacciones_mx


def _bronze(spark, lineas, archivo="a/f.jsonl", fecha="2026-06-01", ola="ola_1"):
    filas = [(l, hashlib.sha256(l.encode()).hexdigest(), archivo, fecha, ola, "t") for l in lineas]
    return spark.createDataFrame(filas, "linea string, _hash_linea string, _archivo string, _fecha_carga string, "
                                        "_ola string, _id_corrida string")


# ------------------------------------------------------------------------------------------------ Colombia
def _vigente_co(spark, *bronzes, cfg):
    b = bronzes[0]
    for x in bronzes[1:]:
        b = b.unionByName(x)
    ev = transacciones_co.eventos(b)
    vig = transacciones_co.estado_vigente(transacciones_co.eventos_unicos(ev))
    return {r.transaccion_id: r for r in transacciones_co.conformar(vig, cfg).collect()}


def test_co_ordena_por_lsn_no_por_llegada_ni_kafka_ts(spark, cfg_base):
    # El update (lsn 21) llega antes y con kafka_ts menor que el insert (lsn 20).
    r = _vigente_co(spark, _bronze(spark, [evento(2, 21, "u", "APROBADA", kafka_ts=1)], "a/1.jsonl"),
                    _bronze(spark, [evento(2, 20, "c", "PENDIENTE", kafka_ts=99)], "a/2.jsonl", "2026-06-02"),
                    cfg=cfg_base)
    assert r["CO-2"].estado == "APROBADA" and r["CO-2"].orden_cambio == 21


def test_co_duplicados_y_tombstones(spark, cfg_base):
    lineas = [evento(1, 10, "c", "APROBADA"), evento(1, 10, "c", "APROBADA"), tombstone(1, 11)]
    b = _bronze(spark, lineas)
    ev = transacciones_co.eventos(b)
    assert ev.where("es_tombstone").count() == 1
    assert transacciones_co.eventos_unicos(ev).count() == 1
    r = _vigente_co(spark, b, cfg=cfg_base)
    assert r["CO-1"].n_versiones_origen == 1


def test_co_borrado_conserva_ultimo_estado_y_marca_eliminada(spark, cfg_base):
    r = _vigente_co(spark, _bronze(spark, [evento(5, 51, "d"), evento(5, 50, "c", "APROBADA", valor="5000.00")]),
                    cfg=cfg_base)
    assert r["CO-5"].eliminada is True
    assert r["CO-5"].valor == Decimal("5000.00") and r["CO-5"].estado == "APROBADA"


def test_co_solo_borrado_sin_estado_no_se_publica(spark, cfg_base):
    assert _vigente_co(spark, _bronze(spark, [evento(9, 90, "d")]), cfg=cfg_base) == {}


def test_co_fecha_negocio_local_y_tipos(spark, cfg_base):
    r = _vigente_co(spark, _bronze(spark, [evento(10, 100, "c", "REVERSADA", valor="29400.00", comision="350.00",
                                                  fecha="20260601233000")]), cfg=cfg_base)["CO-10"]
    assert str(r.fecha_negocio) == "2026-06-01"                 # en UTC ya seria 2026-06-02
    assert str(r.fecha_hora_utc) == "2026-06-02 04:30:00"
    assert r.valor == Decimal("29400.00") and r.comision_origen == Decimal("350.00")
    assert r.estado == "REVERSADA" and r.referencia_hash is not None


def test_co_linea_ilegible_queda_sin_trx_id(spark):
    ev = transacciones_co.eventos(_bronze(spark, ["{no es json"]))
    assert ev.collect()[0].trx_id is None                       # la regla CO_EVENTO_ILEGIBLE la manda a cuarentena


# ------------------------------------------------------------------------------------------------ Mexico
def _productos(spark, cfg):
    import json
    raw = spark.read.option("multiLine", True).option("primitivesAsString", True).json(
        spark.sparkContext.parallelize([json.dumps(PRODUCTOS)]))
    b = (raw.select("*", F.explode("productos").alias("p")).drop("productos").select("*", "p.*").drop("p")
         .withColumn("_fecha_carga", F.lit("2026-06-01")))
    tax = spark.createDataFrame([(l, "") for l in ["Recaudos", "Recargas", "Corresponsalia bancaria",
                                                    "Pines y entretenimiento", "Movilidad"]],
                                "linea_negocio_corporativa string, descripcion string")
    return catalogos.productos(b, tax, cfg)


def test_mx_bom_trailer_y_formatos(spark, cfg_base):
    texto = _mx(["200;F8;mx-004001;400203;tpv ;$1,024.50;9.00;Approved;2026-06-30T09:36:11-06:00;"
                 "2026-06-30T09:36:11-06:00;55"], trl=(2, "1024.50"), bom=True)
    b = _bronze(spark, texto.split("\n"), "mx/plataforma_transacciones/fecha_carga=2026-07-01/trx_mx_20260630.csv")
    arch = transacciones_mx.archivos(b).collect()[0]
    assert arch.encabezado_ok is True                           # el BOM no rompe el encabezado
    assert (arch.filas_cargadas, arch.trl_conteo) == (1, 2)    # TRL declara 2 filas: no cuadra
    assert arch.suma_cargada == Decimal("1024.50") and str(arch.dia_operacion) == "2026-06-30"
    r = transacciones_mx.registros(transacciones_mx.lineas(b), cfg_base).collect()[0]
    assert r.comercio_id == 4001 and r.canal_origen == "TPV" and r.valor == Decimal("1024.50")
    assert r.estado == "APROBADA" and str(r.fecha_hora_local) == "2026-06-30 09:36:11"
    assert str(r.fecha_hora_utc) == "2026-06-30 15:36:11"


def test_mx_estado_vigente_y_sku_por_vigencia(spark, cfg_base):
    lineas = [MX_ENC,
              "7;F;MX-004001;400203;TPV;100.00;9.00;APROBADA;01/06/2026 10:00:00;01/06/2026 10:00:00;55",
              "7;F;MX-004001;400203;TPV;100.00;9.00;CANCELADA;01/06/2026 10:00:00;01/06/2026 19:00:00;55",
              "TRL;2;200.00"]
    reg = transacciones_mx.registros(transacciones_mx.lineas(_bronze(spark, lineas, "mx/x/trx_mx_20260601.csv")), cfg_base)
    vig = transacciones_mx.estado_vigente(reg)
    r = transacciones_mx.conformar(vig, _productos(spark, cfg_base)).collect()
    assert len(r) == 1
    assert r[0].estado == "REVERSADA"                           # CANCELADA con FECHA_ACT mas reciente
    assert r[0].producto_cod == "MX-400203"                     # no el producto vencido en 2025-02-28
    assert r[0].transaccion_id == "MX-7" and r[0].n_versiones_origen == 2


def test_mx_estatus_fuera_de_diccionario_queda_nulo(spark, cfg_base):
    lineas = [MX_ENC, "8;F;MX-004001;300101;TPV;10.00;0.50;RARO;01/06/2026 10:00:00;01/06/2026 10:00:00;55"]
    r = transacciones_mx.registros(transacciones_mx.lineas(_bronze(spark, lineas, "mx/x/trx_mx_20260601.csv")), cfg_base)
    assert r.collect()[0].estado is None                        # regla TRX_ESTADO_DESCONOCIDO -> cuarentena


# ------------------------------------------------------------------------------------------------ catalogos y CRM
def test_homologacion_lineas_mx_a_taxonomia(spark, cfg_base):
    p = {r.producto_cod: r.linea_negocio_corporativa for r in _productos(spark, cfg_base).collect()}
    assert p["MX-300101"] == "Recargas" and p["MX-400203"] == "Recaudos" and p["RCD-ENE"] == "Recaudos"


def test_crm_normaliza_ruido_de_formato(spark, cfg_base):
    filas = [("10000001", "CO", "Tienda", "865553463-8", "Tienda", "BOGOTA", "Bogota D.C.", "activo", "plan_basico",
              "07/01/2023", "2023-01-07 18:17:23", "crm/a", "2026-06-01", "ola_1"),
             ("10000001", "CO", "Tienda", "865553463", "Tienda", "Bogota, D.C.", "Bogota D.C.", "ACTIVO", "PLAN_BASICO",
              "20230107", "2023-01-07 18:17:23", "crm/b", "2026-06-08", "ola_1")]
    cols = ("comercio_id pais nombre_comercial documento_tributario segmento ciudad region estado plan_comision "
            "fecha_afiliacion actualizado_en _archivo _fecha_carga _ola").split()
    s = comercios.snapshots(spark.createDataFrame(filas, cols), cfg_base).orderBy("snapshot_fecha").collect()
    claves = ["documento_tributario", "ciudad", "estado", "plan_comision", "fecha_afiliacion"]
    assert [getattr(s[0], c) for c in claves] == [getattr(s[1], c) for c in claves]
    assert s[0].ciudad == "Bogota D.C." and str(s[0].fecha_afiliacion) == "2023-01-07"
