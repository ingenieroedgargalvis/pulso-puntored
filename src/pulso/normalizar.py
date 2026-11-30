"""Funciones de normalizacion reutilizables (columnas de Spark). Sin efectos: faciles de probar."""
from typing import Dict

from pyspark.sql import Column
from pyspark.sql import functions as F

_CON_TILDE = "ÁÉÍÓÚÜÑáéíóúüñ"
_SIN_TILDE = "AEIOUUNaeiouun"


def texto_clave(c: Column) -> Column:
    """Mayusculas, sin tildes, sin puntos ni comas, espacios colapsados. Para comparar y homologar."""
    s = F.upper(F.translate(F.trim(c), _CON_TILDE, _SIN_TILDE))
    s = F.regexp_replace(s, r"[.,]", "")
    return F.trim(F.regexp_replace(s, r"\s+", " "))


def texto_limpio(c: Column) -> Column:
    """Recorta y colapsa espacios, conserva mayusculas/minusculas originales."""
    return F.trim(F.regexp_replace(c, r"\s+", " "))


def mapa(diccionario: Dict) -> Column:
    """Literal map<string,string> a partir de un dict de configuracion."""
    pares = []
    for k, v in diccionario.items():
        pares += [F.lit(str(k)), F.lit(str(v))]
    return F.create_map(*pares) if pares else F.create_map().cast("map<string,string>")


def homologar(c: Column, diccionario: Dict) -> Column:
    """Valor homologado o NULL si no esta en el diccionario (la regla de calidad decide que hacer)."""
    return F.element_at(mapa(diccionario), c)


def decimal_texto(c: Column, precision: int = 18, escala: int = 2) -> Column:
    """Texto -> decimal tolerando simbolo de moneda, separador de miles y espacios ($1,024.50).
    Supuesto: el punto es el separador decimal en todas las fuentes (validado en el perfilado)."""
    limpio = F.regexp_replace(F.trim(c), r"[$,\s]", "")
    return F.when(limpio.rlike(r"^-?\d+(\.\d+)?$"), limpio.cast(f"decimal({precision},{escala})"))


def fecha_multiformato(c: Column) -> Column:
    """yyyy-MM-dd | yyyyMMdd | dd/MM/yyyy -> date. Cada formato se valida con regex antes de convertir."""
    s = F.trim(c)
    return (F.when(s.rlike(r"^\d{4}-\d{2}-\d{2}$"), F.to_date(s, "yyyy-MM-dd"))
             .when(s.rlike(r"^\d{8}$"), F.to_date(s, "yyyyMMdd"))
             .when(s.rlike(r"^\d{2}/\d{2}/\d{4}$"), F.to_date(s, "dd/MM/yyyy")))


def hora_local_mx(c: Column, zona: str) -> Column:
    """Fecha/hora de MX -> timestamp en hora local (wall clock) de `zona`.
    Formatos: 'dd/MM/yyyy HH:mm:ss' (ya es hora local) e ISO 8601 con offset (se convierte a la zona).
    Requiere spark.sql.session.timeZone=UTC."""
    s = F.trim(c)
    iso = F.to_timestamp(s, "yyyy-MM-dd'T'HH:mm:ssXXX")
    return (F.when(s.rlike(r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}:\d{2}$"), F.to_timestamp(s, "dd/MM/yyyy HH:mm:ss"))
             .when(s.rlike(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}([+-]\d{2}:\d{2}|Z)$"),
                   F.from_utc_timestamp(iso, zona)))


def hash_pii(c: Column) -> Column:
    """Datos personales: solo en bronze en claro; en silver se guarda un hash (permite contar/cruzar)."""
    return F.when(c.isNotNull() & (F.trim(c) != ""), F.sha2(F.trim(c), 256))
