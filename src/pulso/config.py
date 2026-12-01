"""Carga de configuracion. Todo lo que depende del entorno vive en conf/<entorno>.yaml;
las reglas de negocio en conf/homologaciones.yaml y las de calidad en conf/reglas_calidad.yaml."""
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

import yaml

# Instalado como wheel (Databricks): conf/ viaja dentro del paquete como pulso/conf.
# Desde el repositorio (Docker, pruebas): conf/ en la raiz del proyecto.
_CONF_EMPAQUETADA = Path(__file__).resolve().parent / "conf"
CONF_DIR_DEFAULT = (_CONF_EMPAQUETADA if (_CONF_EMPAQUETADA / "databricks.yaml").exists()
                    else Path(__file__).resolve().parents[2] / "conf")


@dataclass
class Config:
    entorno: str
    landing_raiz: str
    landing_plantilla: str
    storage_root: Optional[str]
    esquemas: dict
    resultados_dir: str
    spark_master: Optional[str]
    spark_conf: dict
    homologaciones: dict
    reglas: list
    umbrales: dict
    conf_dir: str = str(CONF_DIR_DEFAULT)

    def landing(self, ola: str) -> str:
        """Ruta de la landing para una ola (en S3 real la plantilla puede ignorar la ola)."""
        return self.landing_plantilla.format(raiz=self.landing_raiz, ola=ola)

    @property
    def es_local(self) -> bool:
        return self.storage_root is not None


def _yaml(ruta: Path) -> dict:
    with open(ruta, encoding="utf-8") as f:
        return yaml.safe_load(f) or {}


def cargar(entorno: Optional[str] = None, conf_dir: Optional[str] = None, **sobrescribir) -> Config:
    """Lee la configuracion del entorno. `sobrescribir` acepta landing_raiz, storage_root, esquemas,
    resultados_dir y umbrales (p. ej. para pruebas en una carpeta temporal) sin editar archivos."""
    entorno = entorno or os.environ.get("PULSO_ENV", "local")
    base = Path(conf_dir or os.environ.get("PULSO_CONF_DIR") or CONF_DIR_DEFAULT)
    env = _yaml(base / f"{entorno}.yaml")
    calidad = _yaml(base / "reglas_calidad.yaml")
    s = {k: v for k, v in sobrescribir.items() if v is not None}
    return Config(
        entorno=env["entorno"],
        landing_raiz=s.get("landing_raiz", env["landing"]["raiz"]),
        landing_plantilla=env["landing"]["plantilla"],
        storage_root=s.get("storage_root", env.get("storage_root")),
        esquemas=s.get("esquemas", env["esquemas"]),
        resultados_dir=s.get("resultados_dir", env["resultados_dir"]),
        spark_master=(env.get("spark") or {}).get("master"),
        spark_conf=(env.get("spark") or {}).get("conf") or {},
        homologaciones=_yaml(base / "homologaciones.yaml"),
        reglas=calidad.get("reglas", []),
        umbrales={**calidad.get("umbrales", {}), **s.get("umbrales", {})},
        conf_dir=str(base),
    )
