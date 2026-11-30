"""SCD2 de comercios (unitarias sobre snapshots ya normalizados)."""
from datetime import date, datetime

from pulso import scd2

COLS = ("pais comercio_id nombre_comercial documento_tributario segmento ciudad region estado plan_comision "
        "fecha_afiliacion actualizado_en snapshot_fecha").split()


def _snaps(spark, filas):
    return spark.createDataFrame(filas, ", ".join(
        f"{c} {'bigint' if c == 'comercio_id' else 'date' if c in ('fecha_afiliacion', 'snapshot_fecha') else 'timestamp' if c == 'actualizado_en' else 'string'}"
        for c in COLS))


def _fila(snap, estado="ACTIVO", actualizado=datetime(2023, 1, 7, 18, 0), nombre="Tienda Uno", segmento="Tienda"):
    return ("CO", 1, nombre, "865553463", segmento, "Bogota D.C.", "Bogota D.C.", estado, "PLAN_BASICO",
            date(2023, 1, 7), actualizado, snap)


def test_snapshots_identicos_o_con_mayusculas_no_versionan(spark):
    s = _snaps(spark, [_fila(date(2026, 6, 1)), _fila(date(2026, 6, 8), nombre="TIENDA  UNO"), _fila(date(2026, 6, 15))])
    assert scd2.versiones(s).count() == 1


def test_cambio_y_regreso_crea_tres_versiones(spark):
    # ACTIVO -> SUSPENDIDO -> ACTIVO es historia real (no oscilacion de formato).
    s = _snaps(spark, [_fila(date(2026, 6, 1)),
                       _fila(date(2026, 6, 8), "SUSPENDIDO", datetime(2026, 6, 3, 9, 0)),
                       _fila(date(2026, 6, 15), "ACTIVO", datetime(2026, 6, 12, 9, 0))])
    v = sorted(scd2.versiones(s).collect(), key=lambda r: r.version)
    assert [r.estado for r in v] == ["ACTIVO", "SUSPENDIDO", "ACTIVO"]
    assert [str(r.vigente_desde) for r in v] == ["1900-01-01 00:00:00", "2026-06-03 09:00:00", "2026-06-12 09:00:00"]
    assert [r.es_actual for r in v] == [False, False, True]


def test_sin_actualizado_en_confiable_usa_fecha_del_snapshot(spark):
    # actualizado_en no se movio (queda antes del snapshot anterior): la vigencia arranca el dia del snapshot.
    s = _snaps(spark, [_fila(date(2026, 6, 1)), _fila(date(2026, 6, 8), segmento="Minimercado")])
    v = sorted(scd2.versiones(s).collect(), key=lambda r: r.version)
    assert str(v[1].vigente_desde) == "2026-06-08 00:00:00"


def test_resumen(spark):
    s = _snaps(spark, [_fila(date(2026, 6, 1)), _fila(date(2026, 6, 8), "INACTIVO", datetime(2026, 6, 5))])
    r = scd2.resumen(scd2.versiones(s)).collect()[0]
    assert (r.comercios, r.comercios_con_cambios, r.versiones_totales) == (1, 1, 2)
