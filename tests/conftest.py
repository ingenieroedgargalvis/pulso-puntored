"""Fixtures comunes: una sola SparkSession con Delta para toda la sesion de pruebas."""
import os
import sys
from pathlib import Path

import pytest

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ / "src"))

from pulso import config  # noqa: E402
from pulso.spark import obtener_spark  # noqa: E402


@pytest.fixture(scope="session")
def cfg_base():
    return config.cargar("local", conf_dir=str(RAIZ / "conf"))


@pytest.fixture(scope="session")
def spark(cfg_base):
    cfg_base.spark_conf["spark.sql.shuffle.partitions"] = "2"
    s = obtener_spark(cfg_base)
    yield s
    s.stop()


