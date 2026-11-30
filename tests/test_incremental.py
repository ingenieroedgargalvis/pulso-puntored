"""R2.1: procesar ola_1 y luego ola_2 (incremental) da exactamente el mismo resultado que una carga completa.
Ademas verifica el resultado esperado de cada caso borde de la landing sintetica."""
from decimal import Decimal

import pytest
from pyspark.sql import DataFrame

import landing_sintetica as L
from tests_util import cfg_para
from pulso.run import ejecutar
from pulso.silver import COLUMNAS_SILVER
from pulso.tablas import Catalogo

TABLAS_COMPARADAS = {
    ("silver", "transacciones"): COLUMNAS_SILVER,
    ("gold", "ventas_diarias"): None,
    ("gold", "ventas_mensual"): None,
    ("gold", "fact_transacciones"): None,
    ("gold", "dim_comercio"): None,
    ("gold", "dim_producto"): None,
    ("gold", "dim_fecha"): None,
    ("gold", "completitud_carga"): None,
}


def contenido(df: DataFrame, columnas=None) -> list:
    """Filas ordenadas y comparables (los arrays se convierten a tuplas)."""
    df = df.select(*(columnas or sorted(df.columns)))
    filas = [tuple(tuple(v) if isinstance(v, list) else v for v in r) for r in df.collect()]
    return sorted(filas, key=lambda f: tuple("" if v is None else str(v) for v in f))


@pytest.fixture(scope="module")
def pipelines(spark, tmp_path_factory):
    raiz = L.escribir(str(tmp_path_factory.mktemp("landing")))
    base = tmp_path_factory.mktemp("lake")
    cfg_inc = cfg_para(raiz, base, "inc")
    cfg_full = cfg_para(raiz, base, "full")
    ids_inc = ejecutar(cfg_inc, ["ola_1", "ola_2"], carga_completa=False, exportar_resultados=False, spark=spark)
    ids_full = ejecutar(cfg_full, ["ola_1", "ola_2"], carga_completa=True, exportar_resultados=False, spark=spark)
    return Catalogo(spark, cfg_inc), Catalogo(spark, cfg_full), ids_inc, ids_full


@pytest.mark.parametrize("capa,tabla", list(TABLAS_COMPARADAS))
def test_incremental_igual_a_carga_completa(pipelines, capa, tabla):
    inc, full, _, _ = pipelines
    cols = TABLAS_COMPARADAS[(capa, tabla)]
    a, b = contenido(inc.leer(capa, tabla), cols), contenido(full.leer(capa, tabla), cols)
    assert len(a) == len(b), f"{capa}.{tabla}: {len(a)} filas incremental vs {len(b)} completa"
    assert a == b


def test_se_ejecutaron_dos_corridas_vs_una(pipelines):
    _, _, ids_inc, ids_full = pipelines
    assert len(ids_inc) == 2 and len(ids_full) == 1


def test_segunda_corrida_fue_incremental(pipelines):
    inc, _, ids_inc, _ = pipelines
    b = {r.id_corrida: r.detalle for r in inc.leer("control", "bitacora_corridas").where("paso = 'silver'").collect()}
    assert b[ids_inc[0]].startswith("total") and b[ids_inc[1]].startswith("incremental")


@pytest.mark.parametrize("trx,esperado", list(L.ESPERADO.items()))
def test_casos_borde(pipelines, trx, esperado):
    inc, _, _, _ = pipelines
    filas = inc.leer("silver", "transacciones").where(f"transaccion_id = '{trx}'").collect()
    assert len(filas) == 1, f"{trx} deberia existir una sola vez"
    r = filas[0].asDict()
    for col, valor in esperado.items():
        real = r[col]
        if isinstance(real, Decimal):
            real = str(real)
        elif col == "fecha_negocio":
            real = str(real)
        assert real == valor, f"{trx}.{col}: {real!r} != {valor!r}"


@pytest.mark.parametrize("trx", L.AUSENTES)
def test_cuarentena(pipelines, trx):
    inc, _, _, _ = pipelines
    assert inc.leer("silver", "transacciones").where(f"transaccion_id = '{trx}'").count() == 0
    q = inc.leer("control", "cuarentena").where(f"registro_id = '{trx}'").collect()
    assert q and "TRX_MONTO_NULO" in q[0].reglas_incumplidas


def test_reverso_tardio_recalcula_solo_su_fecha(pipelines):
    """La ola 2 trae el reverso de CO-4 (junio 1): gold de 2026-06-01 cambia y queda con 1 reversada."""
    inc, _, _, _ = pipelines
    d = {(str(r.fecha_negocio), r.pais, r.linea_negocio_corporativa): r
         for r in inc.leer("gold", "ventas_diarias").collect()}
    co_0601 = d[("2026-06-01", "CO", "Recaudos")]
    assert co_0601.trx_reversadas == 1
    # Efectivas oficiales CO 06-01 Recaudos: 1, 2(06-01), 3, 6, 9, 10 -> 6 (4 reversada, 5 borrada, 7 prueba, 8 centinela)
    assert co_0601.trx_efectivas == 6


# ------------------------------------------------------------------------------------------------ Nivel 3: SCD2
def _versiones(cat, key):
    return sorted(cat.leer("gold", "dim_comercio").where(f"comercio_key = '{key}'").collect(), key=lambda r: r.version)


def test_scd2_ruido_de_formato_no_crea_versiones(pipelines):
    """10000001 cambia ciudad 'Bogota D.C.' -> 'BOGOTA', NIT sin DV, nombre en mayusculas y fecha dd/MM:
    es ruido, debe seguir con una sola version."""
    inc, _, _, _ = pipelines
    v = _versiones(inc, "CO-10000001")
    assert len(v) == 1 and v[0].es_actual and v[0].ciudad == "Bogota D.C."


def test_scd2_cambio_real_crea_version_con_vigencia_de_actualizado_en(pipelines):
    inc, _, _, _ = pipelines
    v = _versiones(inc, "MX-4002")
    assert [r.estado for r in v] == ["ACTIVO", "SUSPENDIDO"]
    assert str(v[0].vigente_desde) == "1900-01-01 00:00:00"
    assert str(v[1].vigente_desde) == "2026-06-20 10:00:00" == str(v[0].vigente_hasta)
    assert v[1].es_actual and not v[0].es_actual


def test_scd2_atributos_al_momento_vs_actuales(pipelines):
    inc, _, _, _ = pipelines
    f = {r.transaccion_id: r for r in inc.spark.table(f"{inc.cfg.esquemas['gold']}.v_fact_comercio")
         .where("comercio_key = 'MX-4002'").collect()}
    assert f["MX-101"].estado_al_momento == "ACTIVO" and f["MX-101"].estado_actual == "SUSPENDIDO"   # 2026-06-01
    assert f["MX-201"].estado_al_momento == "SUSPENDIDO"                                            # 2026-06-30


def test_scd2_comercio_sin_crm_es_inferido_y_comercio_tardio_no(pipelines):
    inc, _, _, _ = pipelines
    assert _versiones(inc, "CO-99990001")[0].es_inferido is True
    assert _versiones(inc, "CO-10000009")[0].es_inferido is False      # llego al CRM en la ola 2


# ------------------------------------------------------------------------------------------------ Nivel 3: alertas
def test_alertas_de_la_segunda_corrida(pipelines):
    inc, _, ids_inc, _ = pipelines
    a = {r.alerta: r for r in inc.leer("control", "alertas").where(f"id_corrida = '{ids_inc[1]}'").collect()}
    assert "DIA_INCOMPLETO" in a and "2026-06-30" in a["DIA_INCOMPLETO"].detalle
    # El reverso tardio de CO-4 cambia una cifra ya publicada de junio: Finanzas debe enterarse.
    assert "CIFRAS_PUBLICADAS_CAMBIARON" in a and "2026-06-01 CO: -1 efectivas" in a["CIFRAS_PUBLICADAS_CAMBIARON"].detalle


def test_bitacora_por_fuente(pipelines):
    inc, _, ids_inc, _ = pipelines
    b = {r.fuente: r for r in inc.leer("control", "bitacora_corridas")
         .where(f"id_corrida = '{ids_inc[0]}' AND paso = 'silver_fuente'").collect()}
    assert b["mx_transacciones"].filas_leidas == 8 and b["mx_transacciones"].filas_cuarentena == 1
    assert b["co_transacciones_cdc"].filas_leidas == 14


def test_dia_incompleto_mx(pipelines):
    inc, _, _, _ = pipelines
    c = inc.leer("gold", "completitud_carga").collect()
    assert [(str(r.fecha_negocio), r.pais, r.filas_esperadas, r.filas_cargadas) for r in c] == [("2026-06-30", "MX", 3, 2)]
