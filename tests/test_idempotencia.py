"""R3.3: re-ejecutar una ola no cambia ningun resultado.

Dos escenarios:
1. Re-ejecucion normal de ola_2: bronze reconoce los archivos ya ingeridos y silver/gold no cambian.
2. Reproceso total forzado (--reproceso-total): se reconstruye silver/gold desde bronze y el resultado es
   el mismo (las llaves y el estado vigente no dependen del orden ni de cuantas veces se procese).
"""
import pytest

import landing_sintetica as L
from test_incremental import TABLAS_COMPARADAS, contenido
from tests_util import cfg_para
from pulso.run import ejecutar
from pulso.tablas import Catalogo


def foto(cat):
    return {k: contenido(cat.leer(*k), cols) for k, cols in TABLAS_COMPARADAS.items()}


@pytest.fixture(scope="module")
def lake(spark, tmp_path_factory):
    raiz = L.escribir(str(tmp_path_factory.mktemp("landing_idem")))
    cfg = cfg_para(raiz, tmp_path_factory.mktemp("lake_idem"), "idem")
    ejecutar(cfg, ["ola_1", "ola_2"], exportar_resultados=False, spark=spark)
    cat = Catalogo(spark, cfg)
    return cfg, cat, foto(cat)


def test_reejecutar_ola_2_no_cambia_resultados(spark, lake):
    cfg, cat, antes = lake
    archivos_antes = cat.leer("bronze", "co_transacciones_cdc").count()
    ejecutar(cfg, ["ola_2"], exportar_resultados=False, spark=spark)
    assert cat.leer("bronze", "co_transacciones_cdc").count() == archivos_antes   # bronze no duplica
    despues = foto(cat)
    for k in antes:
        assert despues[k] == antes[k], f"{k} cambio al re-ejecutar ola_2"
    ultima = cat.leer("control", "bitacora_corridas").orderBy("fin", ascending=False).where("paso = 'silver'").first()
    assert ultima.detalle.startswith("incremental") and ultima.filas_leidas == 0


def test_reproceso_total_da_el_mismo_resultado(spark, lake):
    cfg, cat, antes = lake
    ejecutar(cfg, ["ola_2"], exportar_resultados=False, forzar_total=True, spark=spark)
    despues = foto(cat)
    for k in antes:
        assert despues[k] == antes[k], f"{k} cambio con reproceso total"
