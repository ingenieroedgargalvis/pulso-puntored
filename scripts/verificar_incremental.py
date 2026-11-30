"""R2.1 sobre los datos reales: compara el resultado incremental (tablas actuales, procesadas ola por ola)
contra una carga completa de todas las olas en UNA corrida, en tablas separadas.

    docker compose run --rm pulso python scripts/verificar_incremental.py

Requisito: haber corrido antes el pipeline ola por ola (python -m pulso.run --todas).
Salida: resultados/verificacion_incremental.csv (tabla, filas_incremental, filas_completa,
filas_solo_incremental, filas_solo_completa, iguales).
"""
import logging
import sys

from pulso import config, exportar
from pulso.run import ejecutar
from pulso.silver import COLUMNAS_SILVER
from pulso.spark import obtener_spark
from pulso.tablas import Catalogo

TABLAS = [("silver", "transacciones", COLUMNAS_SILVER), ("gold", "ventas_diarias", None),
          ("gold", "ventas_mensual", None), ("gold", "fact_transacciones", None),
          ("gold", "dim_comercio", None), ("gold", "completitud_carga", None)]


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s", stream=sys.stdout)
    cfg = config.cargar()
    spark = obtener_spark(cfg)
    inc = Catalogo(spark, cfg)
    inc.preparar()
    cfg_cmp = config.cargar(storage_root="/tmp/pulso_carga_completa",
                            resultados_dir="/tmp/pulso_carga_completa/resultados",
                            esquemas={c: f"cmp_{c}" for c in cfg.esquemas})
    ejecutar(cfg_cmp, None, carga_completa=True, exportar_resultados=False, spark=spark)
    cmp = Catalogo(spark, cfg_cmp)

    filas = []
    for capa, tabla, cols in TABLAS:
        a, b = inc.leer(capa, tabla), cmp.leer(capa, tabla)
        cols = cols or sorted(a.columns)
        a, b = a.select(*cols), b.select(*cols)
        solo_a, solo_b = a.exceptAll(b).count(), b.exceptAll(a).count()
        filas.append((f"{capa}.{tabla}", a.count(), b.count(), solo_a, solo_b, solo_a == 0 and solo_b == 0))
    df = spark.createDataFrame(filas, "tabla string, filas_incremental long, filas_completa long, "
                                      "filas_solo_incremental long, filas_solo_completa long, iguales boolean")
    df.show(truncate=False)
    exportar.a_csv(df, f"{cfg.resultados_dir}/verificacion_incremental.csv")
    return 0 if all(f[-1] for f in filas) else 1


if __name__ == "__main__":
    sys.exit(main())
