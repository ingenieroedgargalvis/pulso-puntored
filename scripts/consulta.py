"""Ejecuta SQL ad hoc contra las tablas del lakehouse (util para revisar y para la sustentacion).

    docker compose run --rm pulso python scripts/consulta.py "SELECT * FROM {gold}.ventas_mensual"
    docker compose run --rm pulso python scripts/consulta.py -f mi_consulta.sql

Placeholders disponibles: {bronze} {silver} {gold} {control}.
"""
import argparse
import sys

from pulso import config, modelo
from pulso.spark import obtener_spark
from pulso.tablas import Catalogo


def main():
    p = argparse.ArgumentParser()
    p.add_argument("sql", nargs="*")
    p.add_argument("-f", "--archivo")
    p.add_argument("-n", "--filas", type=int, default=50)
    p.add_argument("--entorno")
    a = p.parse_args()
    textos = [open(a.archivo, encoding="utf-8").read()] if a.archivo else a.sql
    cfg = config.cargar(a.entorno)
    cat = Catalogo(obtener_spark(cfg), cfg)
    cat.preparar()
    modelo.crear_vistas(cat)
    for t in textos:
        for sentencia in [s for s in t.split(";") if s.strip()]:
            print(f"\n>>> {sentencia.strip()[:200]}")
            cat.spark.sql(sentencia.format(**cat.sql_vars())).show(a.filas, truncate=False)
    return 0


if __name__ == "__main__":
    sys.exit(main())
