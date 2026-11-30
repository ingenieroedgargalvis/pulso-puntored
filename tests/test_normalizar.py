"""Parseo y normalizacion de valores crudos (montos, fechas, textos)."""
from datetime import date, datetime
from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from pulso import normalizar as N


def _uno(spark, valores, fn, tipo="string"):
    df = spark.createDataFrame([(v,) for v in valores], f"v {tipo}")
    return [r[0] for r in df.select(fn(F.col("v"))).collect()]


def test_decimal_texto_tolera_moneda_y_miles(spark):
    r = _uno(spark, ["29400.00", "$1,024.50", " $50.00 ", "100", "", None, "abc", "1.5e3"], N.decimal_texto)
    assert r == [Decimal("29400.00"), Decimal("1024.50"), Decimal("50.00"), Decimal("100.00"),
                 None, None, None, None]


def test_fecha_multiformato(spark):
    r = _uno(spark, ["2024-09-06", "20251229", "26/12/2019", "2019-13-01", "xx", None], N.fecha_multiformato)
    assert r == [date(2024, 9, 6), date(2025, 12, 29), date(2019, 12, 26), None, None, None]


def test_hora_local_mx_formato_local_e_iso_con_offset(spark):
    zona = "America/Mexico_City"
    r = _uno(spark, ["01/06/2026 12:17:03", "2026-07-31T09:36:11-06:00", "2026-07-31T15:36:11Z", "31/02/2026 10:00:00"],
             lambda c: N.hora_local_mx(c, zona))
    # dd/MM ya es hora local; ISO se convierte a la hora de pared de Ciudad de Mexico (UTC-6, sin horario de verano).
    assert r[0] == datetime(2026, 6, 1, 12, 17, 3)
    assert r[1] == datetime(2026, 7, 31, 9, 36, 11)
    assert r[2] == datetime(2026, 7, 31, 9, 36, 11)
    assert r[3] is None


@pytest.mark.parametrize("entrada,esperado", [
    ("Bogota, D.C.", "BOGOTA DC"), ("  medellin ", "MEDELLIN"), ("Cd. de México", "CD DE MEXICO"),
    ("Ciudad   de Mexico", "CIUDAD DE MEXICO"),
])
def test_texto_clave(spark, entrada, esperado):
    assert _uno(spark, [entrada], N.texto_clave) == [esperado]


def test_homologar_devuelve_nulo_si_no_existe(spark):
    d = {"APROBADA": "APROBADA", "CANCELADA": "REVERSADA"}
    assert _uno(spark, ["CANCELADA", "APROBADA", "OTRO"], lambda c: N.homologar(c, d)) == ["REVERSADA", "APROBADA", None]


def test_hash_pii(spark):
    r = _uno(spark, ["3145334318", " 3145334318 ", "", None], N.hash_pii)
    assert r[0] == r[1] and len(r[0]) == 64
    assert r[2] is None and r[3] is None
