"""Evaluacion de alertas de operacion (R3.4). Definiciones en conf/alertas.yaml."""
import logging
import statistics
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import yaml
from pyspark.sql import functions as F

from pulso.tablas import Catalogo

log = logging.getLogger(__name__)

ESQUEMA = ("id_corrida string, alerta string, severidad string, destinatario string, detalle string, "
           "valor double, umbral double, registrado_en timestamp")


def definiciones(cat: Catalogo) -> dict:
    ruta = Path(cat.cfg.conf_dir) / "alertas.yaml"
    if not ruta.exists():
        return {"destinatarios": {}, "alertas": []}
    with open(ruta, encoding="utf-8") as f:
        return yaml.safe_load(f)


class Evaluador:
    def __init__(self, cat: Catalogo, id_corrida: str):
        self.cat, self.id_corrida = cat, id_corrida
        d = definiciones(cat)
        self.dest = d.get("destinatarios", {})
        self.defs = {a["id"]: a for a in d.get("alertas", [])}
        self.filas = []

    def disparar(self, alerta: str, detalle: str, valor: float = None, umbral: float = None):
        a = self.defs.get(alerta)
        if a is None:
            return
        destinos = a["destinatario"] if isinstance(a["destinatario"], list) else [a["destinatario"]]
        texto_dest = " | ".join(self.dest.get(x, x) for x in destinos)
        ahora = datetime.now(timezone.utc).replace(tzinfo=None)
        self.filas.append((self.id_corrida, alerta, a["severidad"], texto_dest, detalle[:1000],
                           None if valor is None else float(valor), None if umbral is None else float(umbral), ahora))
        log.warning("ALERTA %s [%s] -> %s: %s", alerta, a["severidad"], texto_dest, detalle)

    def guardar(self):
        if self.filas:
            df = self.cat.spark.createDataFrame(self.filas, ESQUEMA)
            self.cat.escribir(df, "control", "alertas", modo="append")
        return len(self.filas)

    def param(self, alerta: str, clave: str, defecto):
        return (self.defs.get(alerta) or {}).get(clave, defecto)


def foto_publicada(cat: Catalogo, fechas: Optional[list]) -> dict:
    """Cifras de gold.ventas_diarias por (fecha, pais) ANTES de recalcular: para medir que cambio."""
    if not cat.existe("gold", "ventas_diarias") or fechas == []:
        return {}
    d = cat.leer("gold", "ventas_diarias")
    if fechas is not None:
        d = d.where(F.col("fecha_negocio").isin(fechas))
    return {(str(r.fecha_negocio), r.pais): (int(r.e), float(r.v), int(r.r)) for r in
            d.groupBy("fecha_negocio", "pais").agg(F.sum("trx_efectivas").alias("e"),
                                                   F.sum("valor_efectivo_local").alias("v"),
                                                   F.sum("trx_reversadas").alias("r")).collect()}


def evaluar_corrida(ev: Evaluador, cat: Catalogo, fechas: Optional[list], antes: dict, duracion_s: float,
                    leidas: dict):
    # --- dias incompletos de las fechas de esta corrida
    if cat.existe("gold", "completitud_carga"):
        c = cat.leer("gold", "completitud_carga")
        if fechas is not None:
            c = c.where(F.col("fecha_negocio").isin(fechas))
        for r in c.collect():
            ev.disparar("DIA_INCOMPLETO", f"{r.pais} {r.fecha_negocio}: se esperaban {r.filas_esperadas} filas y "
                                          f"llegaron {r.filas_cargadas} ({r.archivo})",
                        r.filas_cargadas, r.filas_esperadas)

    # --- cifras ya publicadas que cambiaron
    if antes:
        despues = foto_publicada(cat, sorted({f for f, _ in antes}))
        umbral = ev.param("CIFRAS_PUBLICADAS_CAMBIARON", "umbral_trx", 1)
        cambios = []
        for k, (e0, v0, r0) in antes.items():
            e1, v1, r1 = despues.get(k, (0, 0.0, 0))
            # Cualquier cambio cuenta: un reverso tardio y una aprobacion tardia el mismo dia dejan las
            # efectivas iguales, pero Finanzas igual debe saber que la cifra publicada se movio.
            if abs(e1 - e0) >= umbral or abs(r1 - r0) >= umbral or abs(v1 - v0) >= 0.005:
                cambios.append((k, e1 - e0, v1 - v0, r1 - r0))
        if cambios:
            total_e = sum(c[1] for c in cambios)
            total_r = sum(c[3] for c in cambios)
            total_v = sum(c[2] for c in cambios)
            muestra = ", ".join(f"{f} {p}: {de:+d} efectivas ({dr:+d} reversadas)" for (f, p), de, dv, dr in sorted(cambios)[:15])
            ev.disparar("CIFRAS_PUBLICADAS_CAMBIARON",
                        f"{len(cambios)} dia/pais ya publicados cambiaron: {total_e:+d} trx efectivas, "
                        f"{total_r:+d} reversadas, {total_v:+,.2f} de valor local. {muestra}", len(cambios), umbral)

    # --- caida de volumen frente al mismo dia de la semana
    if cat.existe("gold", "ventas_diarias"):
        umbral = float(ev.param("CAIDA_VOLUMEN", "umbral_pct", 20))
        minimo = int(ev.param("CAIDA_VOLUMEN", "minimo_dias_referencia", 3))
        d = (cat.leer("gold", "ventas_diarias").groupBy("pais", "fecha_negocio")
             .agg(F.sum("trx_efectivas").alias("trx")).collect())
        serie = {}
        for r in d:
            serie.setdefault(r.pais, {})[r.fecha_negocio] = r.trx
        objetivo = set(fechas) if fechas is not None else None
        for pais, dias in serie.items():
            for fecha, trx in dias.items():
                if objetivo is not None and fecha not in objetivo:
                    continue
                ref = [v for f, v in dias.items() if f != fecha and f.weekday() == fecha.weekday()]
                if len(ref) < minimo:
                    continue
                prom = sum(ref) / len(ref)
                caida = 100.0 * (prom - trx) / prom if prom else 0.0
                if caida >= umbral:
                    ev.disparar("CAIDA_VOLUMEN", f"{pais} {fecha} ({fecha.strftime('%A')}): {trx} trx efectivas vs "
                                                 f"promedio {prom:.0f} del mismo dia de la semana (-{caida:.1f} %)",
                                caida, umbral)

    # --- cuarentena elevada (por debajo del bloqueo)
    umbral = float(ev.param("CUARENTENA_ELEVADA", "umbral_pct", 0.5))
    if cat.existe("control", "cuarentena"):
        q = {r.fuente: r["count"] for r in cat.leer("control", "cuarentena")
             .where(F.col("id_corrida") == ev.id_corrida).groupBy("fuente").count().collect()}
        for fuente, n in q.items():
            total = leidas.get(fuente, 0)
            pct = 100.0 * n / total if total else 0.0
            if pct > umbral:
                ev.disparar("CUARENTENA_ELEVADA", f"{fuente}: {n} de {total} registros en cuarentena ({pct:.2f} %)",
                            pct, umbral)

    # --- duracion anomala
    if cat.existe("control", "bitacora_corridas"):
        factor = float(ev.param("DURACION_ANOMALA", "factor", 2.0))
        minimo = int(ev.param("DURACION_ANOMALA", "minimo_corridas", 3))
        previas = [r.d for r in cat.leer("control", "bitacora_corridas").where(F.col("id_corrida") != ev.id_corrida)
                   .groupBy("id_corrida").agg(F.sum("duracion_s").alias("d")).collect() if r.d]
        if len(previas) >= minimo:
            med = statistics.median(previas)
            if med and duracion_s > factor * med:
                ev.disparar("DURACION_ANOMALA", f"la corrida tardo {duracion_s:.0f} s vs mediana {med:.0f} s",
                            duracion_s, factor * med)
