"""R2.3: el umbral de cuarentena bloquea la publicacion de gold, y lo bloqueado no se pierde.

1. Con un umbral estricto, ola_1 (1 de 8 lineas MX en cuarentena) bloquea: no se publica gold y la
   bitacora registra el paso calidad_umbral como FALLIDA.
2. La siguiente corrida (ola_2, umbral normal) publica gold e incluye las fechas de ola_1 que quedaron
   pendientes en control.gold_pendiente.
"""
import pytest

import landing_sintetica as L
from tests_util import cfg_para
from pulso.run import CorridaBloqueada, ejecutar
from pulso.tablas import Catalogo


@pytest.fixture(scope="module")
def entorno(spark, tmp_path_factory):
    raiz = L.escribir(str(tmp_path_factory.mktemp("landing_bloqueo")))
    base = tmp_path_factory.mktemp("lake_bloqueo")
    estricta = cfg_para(raiz, base, "bloq", umbrales={"cuarentena_max_pct": 5.0, "cuarentena_min_registros": 1})
    normal = cfg_para(raiz, base, "bloq")
    return estricta, normal


def test_umbral_bloquea_y_luego_se_recupera(spark, entorno):
    estricta, normal = entorno
    cat = Catalogo(spark, estricta)

    with pytest.raises(CorridaBloqueada, match="mx_transacciones"):
        ejecutar(estricta, ["ola_1"], exportar_resultados=False, spark=spark)
    assert not cat.existe("gold", "ventas_diarias")                       # no se publico
    pasos = {r.paso: r.estado for r in cat.leer("control", "bitacora_corridas").collect()}
    assert pasos["calidad_umbral"] == "FALLIDA"
    assert cat.leer("control", "gold_pendiente").where("todas").count() == 1

    ejecutar(normal, ["ola_2"], exportar_resultados=False, spark=spark)   # umbral normal: publica
    fechas = {str(r.fecha_negocio) for r in cat.leer("gold", "ventas_diarias").select("fecha_negocio").collect()}
    assert {"2026-06-01", "2026-06-02", "2026-06-30"} <= fechas           # incluye lo de ola_1
    assert cat.leer("control", "gold_pendiente").count() == 0
