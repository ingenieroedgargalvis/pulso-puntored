"""Utilidades de pruebas sin dependencia de fixtures."""
from pathlib import Path

from pulso import config

RAIZ = Path(__file__).resolve().parents[1]


def cfg_para(landing: str, base, prefijo: str, umbrales: dict = None):
    """Config aislada: landing sintetica, tablas en una carpeta temporal y esquemas con prefijo propio
    (el catalogo local se comparte en la sesion de Spark). Los umbrales son los de produccion salvo
    que la prueba los cambie."""
    return config.cargar(
        "local", conf_dir=str(RAIZ / "conf"),
        landing_raiz=str(landing),
        storage_root=str(Path(base) / f"data_{prefijo}"),
        resultados_dir=str(Path(base) / f"resultados_{prefijo}"),
        esquemas={c: f"{prefijo}_{c}" for c in ("bronze", "silver", "gold", "control")},
        umbrales=umbrales,
    )
