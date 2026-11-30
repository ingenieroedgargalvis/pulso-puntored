"""Impacto monetario aproximado de cada hallazgo sobre transacciones efectivas (APROBADA final).

Calculo exploratorio en Python puro; las cifras oficiales salen del pipeline (gold).
    python scripts/perfilado_impacto.py dataset_pulso_ESENCIAL-2026 docs/detallado/perfilado_impacto.txt
"""
import csv
import json
import os
import re
import sys
from collections import Counter, defaultdict
from decimal import Decimal

ROOT = sys.argv[1]
sys.stdout = open(sys.argv[2], "w", encoding="utf-8", buffering=1)
OLAS = sorted(d for d in os.listdir(ROOT) if d.startswith("ola_"))
D = Decimal


def files(ola, rel, ext):
    out = []
    for dp, _, fs in os.walk(os.path.join(ROOT, ola, "landing", rel)):
        out += [os.path.join(dp, f) for f in fs if f.endswith(ext)]
    return sorted(out)


prods = json.load(open(files(OLAS[0], "catalogos/productos", ".json")[-1], encoding="utf-8"))["productos"]
pco = {p["producto_cod"]: p for p in prods if p["pais"] == "CO"}
pmx = {p["sku_origen"]: p for p in prods if p["pais"] == "MX" and p["activo"]}


def fuera(p, v):
    return not (D(str(p["limites"]["monto_min"])) <= v <= D(str(p["limites"]["monto_max"])))


def com_cat(p, v):
    c = p["comision"]
    return D(str(c["valor"])) if c["tipo"] == "FIJA" else (v * D(str(c["valor"])) / 100).quantize(D("0.01"))


# ------------------------------------------------------------------ CO
ev = []
for ola in OLAS:
    for f in files(ola, "co/core_transacciones_cdc", ".jsonl"):
        for line in open(f, encoding="utf-8"):
            m = json.loads(line)
            if m.get("value"):
                m["_ola"] = ola
                ev.append(m)
by = defaultdict(dict)
for e in ev:
    by[e["key"]["trx_id"]][e["value"]["source"]["lsn"]] = e
final = {k: v[max(v)] for k, v in by.items()}

ef = [f["value"]["after"] for f in final.values() if f["value"]["op"] != "d" and f["value"]["after"]["estado"] == "APROBADA"]
tot_v = sum(D(a["valor"]) for a in ef)
tot_c = sum(D(a["comision"]) for a in ef if a["comision"] is not None)
print("== CO (estado final por lsn, sin borrados) ==")
print(f"efectivas brutas: {len(ef)} trx, valor {tot_v:,.2f} COP, comision {tot_c:,.2f} COP")
test = [a for a in ef if a["producto_cod"] == "TST-001" or str(a["comercio_id"]).startswith("9999")]
print(f"prueba (TST-001/9999*): {len(test)} trx, valor {sum(D(a['valor']) for a in test):,.2f}")
out = [a for a in ef if a["producto_cod"] in pco and fuera(pco[a["producto_cod"]], D(a["valor"]))]
print(f"fuera de limites: {len(out)} trx, valor {sum(D(a['valor']) for a in out):,.2f} ({100 * sum(D(a['valor']) for a in out) / tot_v:.1f}% del valor bruto)")
nul = [a for a in ef if a["comision"] is None]
print(f"comision nula: {len(nul)} trx, ingreso imputable por catalogo {sum(com_cat(pco[a['producto_cod']], D(a['valor'])) for a in nul if a['producto_cod'] in pco):,.2f}")
# sin deduplicar: sumar todas las apariciones de eventos c APROBADA
dup_extra = Counter()
seen = Counter((e["key"]["trx_id"], e["value"]["source"]["lsn"]) for e in ev)
for (k, l), n in seen.items():
    if n > 1:
        a = by[k][l]["value"].get("after")
        if a and a["estado"] == "APROBADA":
            dup_extra["trx"] += n - 1
            dup_extra["valor"] += D(a["valor"]) * (n - 1)
print(f"si no se deduplica (eventos APROBADA repetidos): +{dup_extra['trx']} trx, +{dup_extra['valor']:,.2f} valor")
# usar el primer evento en vez del ultimo (estado vigente mal elegido)
first_appr = sum(1 for k, v in by.items() if v[min(v)]["value"].get("after") and v[min(v)]["value"]["after"]["estado"] == "APROBADA")
print(f"si se toma el primer evento en lugar del ultimo: {first_appr} efectivas vs {len(ef)}")
# ordenar por kafka_ts en vez de lsn
fk = {}
for k, v in by.items():
    last = max(v.values(), key=lambda e: (e["kafka_ts"]))
    fk[k] = last
diff = sum(1 for k in final if final[k] is not fk[k] and (final[k]["value"].get("after") or {}).get("estado") != (fk[k]["value"].get("after") or {}).get("estado"))
print(f"trx cuyo estado vigente cambia si se ordena por kafka_ts: {diff}")
# borrados
dels = [k for k, f in final.items() if f["value"]["op"] == "d"]
dv = [by[k][max(l for l in by[k] if by[k][l]["value"]["op"] != "d")]["value"]["after"] for k in dels if any(by[k][l]["value"]["op"] != "d" for l in by[k])]
dva = [a for a in dv if a["estado"] == "APROBADA"]
print(f"borrados que estaban APROBADA: {len(dva)} trx, valor {sum(D(a['valor']) for a in dva):,.2f}")
rev = [f["value"]["after"] for f in final.values() if f["value"]["op"] != "d" and f["value"]["after"]["estado"] == "REVERSADA"]
print(f"reversadas finales: {len(rev)} trx, valor {sum(D(a['valor']) for a in rev):,.2f}")
late = [f["value"]["after"] for k, f in final.items() if f["_ola"] != OLAS[0] and f["value"].get("after") and str(f["value"]["after"]["fecha_trx"]).startswith("202606")]
print(f"trx de junio cuyo estado final llega en ola_2: {len(late)} -> {Counter(a['estado'] for a in late)}")

# ------------------------------------------------------------------ MX
print("\n== MX ==")


def monto(s):
    s = (s or "").strip().replace("$", "").replace(",", "")
    return D(s) if s else None


rows = []
for ola in OLAS:
    for f in files(ola, "mx/plataforma_transacciones", ".csv"):
        lines = open(f, encoding="utf-8-sig").read().splitlines()
        trl = [l for l in lines if l.startswith("TRL")]
        data = [l for l in lines if l.strip() and not l.startswith("TRL")]
        rr = list(csv.DictReader(data, delimiter=";"))
        for r in rr:
            r["_f"] = os.path.basename(f)
        rows += rr
        if trl:
            t = trl[-1].split(";")
            s = sum((monto(r["MONTO"]) or D(0)) for r in rr)
            if int(t[1]) != len(rr) or D(t[2]) != s:
                print(f"TRL no cuadra {os.path.basename(f)}: trl={t[1]} filas / {t[2]} monto; cargado={len(rr)} / {s}; faltan {int(t[1]) - len(rr)} filas y {D(t[2]) - s:,.2f} MXN")
EST = {"APROBADA": "APROBADA", "APPROVED": "APROBADA", "RECHAZADA": "RECHAZADA", "DECLINED": "RECHAZADA",
       "PENDIENTE": "PENDIENTE", "PENDING": "PENDIENTE", "CANCELADA": "REVERSADA"}
uniq = {}
for r in rows:
    uniq[r["ID_OPERACION"]] = r
ef = [r for r in uniq.values() if EST.get(r["ESTATUS"].strip().upper()) == "APROBADA"]
tot = sum((monto(r["MONTO"]) or D(0)) for r in ef)
print(f"efectivas (homologando estatus, dedup por ID_OPERACION): {len(ef)} trx, monto {tot:,.2f} MXN")
estr = [r for r in uniq.values() if r["ESTATUS"] in ("APROBADA",)]
print(f"si NO se homologa estatus (solo 'APROBADA' literal): {len(estr)} trx -> se pierden {len(ef) - len(estr)}")
dol = [r for r in ef if "$" in r["MONTO"]]
print(f"montos con '$' (fallan un cast directo): {len(dol)} trx, {sum(monto(r['MONTO']) for r in dol):,.2f} MXN ({100 * sum(monto(r['MONTO']) for r in dol) / tot:.1f}% del monto)")
tst = [r for r in ef if r["ID_COMERCIO"].upper().endswith("999999")]
print(f"comercio de prueba MX-999999: {len(tst)} trx, {sum((monto(r['MONTO']) or D(0)) for r in tst):,.2f} MXN")
nulm = [r for r in ef if monto(r["MONTO"]) is None]
print(f"MONTO nulo en efectivas: {len(nulm)}")
fu = [r for r in ef if r["SKU"] in pmx and monto(r["MONTO"]) is not None and fuera(pmx[r["SKU"]], monto(r["MONTO"]))]
print(f"fuera de limites: {len(fu)} trx, {sum(monto(r['MONTO']) for r in fu):,.2f} MXN; valores: {sorted({str(monto(r['MONTO'])) for r in fu})}")
dup = len(rows) - len(uniq)
print(f"filas duplicadas por ID_OPERACION: {dup}")
iso = [r for r in rows if "T" in r["FECHA_HORA"]]
print(f"fechas ISO (archivo 31/07): {len(iso)} filas")
print("SKU 400203: catalogo activo ->", pmx["400203"]["producto_cod"], pmx["400203"]["linea_negocio"])
print("FIN IMPACTO")
