"""Perfilado de detalle: preguntas puntuales que dejo abiertas scripts/perfilado.py.

    python scripts/perfilado_detalle.py dataset_pulso_ESENCIAL-2026 docs/detallado/perfilado_detalle.txt
"""
import csv
import json
import os
import re
import sys
import unicodedata
from collections import Counter, defaultdict
from decimal import Decimal, InvalidOperation

ROOT = sys.argv[1]
sys.stdout = open(sys.argv[2], "w", encoding="utf-8", buffering=1)
OLAS = sorted(d for d in os.listdir(ROOT) if d.startswith("ola_"))


def files(ola, rel, ext):
    out = []
    for dp, _, fs in os.walk(os.path.join(ROOT, ola, "landing", rel)):
        out += [os.path.join(dp, f) for f in fs if f.endswith(ext)]
    return sorted(out)


def nt(s):
    s = unicodedata.normalize("NFKD", (s or "").strip()).encode("ascii", "ignore").decode()
    return re.sub(r"\s+", " ", re.sub(r"[.,]", "", s.upper())).strip()


# ------------------------------------------------------------ CRM: cambios residuales
print("=== CRM: pares de valores de ciudad que cambian entre snapshots (normalizados) ===")
snaps = []
for ola in OLAS:
    for f in files(ola, "crm/comercios", ".csv"):
        snaps.append((re.search(r"snapshot_fecha=([\d-]+)", f).group(1), f))
prev = None
pares_ciudad = Counter()
pares_doc = Counter()
pares_otros = Counter()
hist = defaultdict(list)
for fecha, f in snaps:
    cur = {r["comercio_id"]: r for r in csv.DictReader(open(f, encoding="utf-8"))}
    for k, r in cur.items():
        hist[k].append((fecha, r))
    if prev:
        for k in set(cur) & set(prev):
            a, b = prev[k], cur[k]
            if nt(a["ciudad"]) != nt(b["ciudad"]):
                pares_ciudad[(a["ciudad"], b["ciudad"])] += 1
            da = re.sub(r"[^0-9A-Z]", "", a["documento_tributario"].upper())
            db = re.sub(r"[^0-9A-Z]", "", b["documento_tributario"].upper())
            if da != db:
                pares_doc[(a["pais"], a["documento_tributario"], b["documento_tributario"])] += 1
            for c in ("segmento", "estado", "plan_comision", "region"):
                if nt(a[c]) != nt(b[c]):
                    pares_otros[(c, a[c], b[c])] += 1
    prev = cur
print(pares_ciudad.most_common(25))
print("\n=== CRM: documento_tributario que cambia (muestras) ===")
for x in list(pares_doc.items())[:20]:
    print(x)
print("tipos:", Counter(
    "solo falta DV" if re.sub(r"\D", "", b)[: len(re.sub(r"\D", "", a))] == re.sub(r"\D", "", a) or re.sub(r"\D", "", a)[: len(re.sub(r"\D", "", b))] == re.sub(r"\D", "", b)
    else "distinto" for (p, a, b) in pares_doc))
print("\n=== CRM: otros cambios (segmento/estado/plan/region) ===")
print(pares_otros.most_common(30))

# comercios que oscilan (A->B->A) en ciudad normalizada
osc = 0
for k, h in hist.items():
    vals = [nt(r["ciudad"]) for _, r in h]
    comp = [v for i, v in enumerate(vals) if i == 0 or v != vals[i - 1]]
    if len(comp) >= 3 and comp[0] == comp[2]:
        osc += 1
print("\ncomercios cuya ciudad oscila A->B->A:", osc)

# actualizado_en vs cambios de negocio "duros" (sin ciudad/documento/nombre/fecha, que son ruido)
duras = ("estado", "plan_comision", "segmento", "region")
tabla = Counter()
for k, h in hist.items():
    for (f1, a), (f2, b) in zip(h, h[1:]):
        cambio = any(nt(a[c]) != nt(b[c]) for c in duras)
        ts = a["actualizado_en"] != b["actualizado_en"]
        tabla[("cambio_duro" if cambio else "sin_cambio_duro", "ts_cambia" if ts else "ts_igual")] += 1
        if ts and not cambio:
            tabla[("ts sin cambio duro, columnas que difieren:", tuple(c for c in a if c != "actualizado_en" and nt(a[c]) != nt(b[c])))] += 1
print("actualizado_en vs cambio en", duras, ":", dict(tabla))
# actualizado_en dentro de la semana del snapshot?
dentro = Counter()
for k, h in hist.items():
    for (f1, a), (f2, b) in zip(h, h[1:]):
        if a["actualizado_en"] != b["actualizado_en"]:
            dentro[f1 < b["actualizado_en"][:10] <= f2] += 1
print("cuando actualizado_en cambia, cae entre los dos snapshots:", dict(dentro))
# version de un comercio con cambios reales
ej = next((k for k, h in hist.items() if len({nt(r["segmento"]) for _, r in h}) > 1), None)
if ej:
    print("ejemplo historia comercio", ej)
    for fch, r in hist[ej]:
        print("  ", fch, {c: r[c] for c in ("segmento", "ciudad", "estado", "plan_comision", "documento_tributario", "fecha_afiliacion", "actualizado_en")})

# comercios que aparecen en transacciones antes que en el CRM
first_seen = {k: h[0][0] for k, h in hist.items()}
print("\ncomercios nuevos por snapshot (primera aparicion):", sorted(Counter(first_seen.values()).items()))

# ------------------------------------------------------------ MX: duplicados en mismo archivo
print("\n=== MX: duplicados de ID_OPERACION dentro del archivo (no identicos) ===")
cnt = 0
for ola in OLAS:
    for f in files(ola, "mx/plataforma_transacciones", ".csv"):
        lines = open(f, encoding="utf-8-sig").read().splitlines()
        rows = list(csv.DictReader([l for l in lines if l.strip() and not l.startswith("TRL")], delimiter=";"))
        g = defaultdict(list)
        for r in rows:
            g[r["ID_OPERACION"]].append(r)
        for k, v in g.items():
            if len(v) > 1 and len({tuple(r.values()) for r in v}) > 1 and cnt < 8:
                cnt += 1
                print(os.path.basename(f), [(r["ID_COMERCIO"], r["CANAL"], r["MONTO"], r["ESTATUS"]) for r in v])
print("\n=== MX: MONTO nulo ===")
nul = Counter()
mx_ids = Counter()
for ola in OLAS:
    for f in files(ola, "mx/plataforma_transacciones", ".csv"):
        lines = open(f, encoding="utf-8-sig").read().splitlines()
        for r in csv.DictReader([l for l in lines if l.strip() and not l.startswith("TRL")], delimiter=";"):
            if not r["MONTO"].strip():
                nul[(r["ESTATUS"], r["SKU"], os.path.basename(f)[7:13])] += 1
            m = re.search(r"(\d+)$", r["ID_COMERCIO"])
            mx_ids[r["ID_COMERCIO"] if not m else ("MX-999999" if m.group(1) == "999999" else "otro")] += 1
print(nul.most_common(15))
print("MX-999999 filas:", mx_ids["MX-999999"])

# ------------------------------------------------------------ CO: comision nula, ¿se corrige luego?
print("\n=== CO: comision nula: ¿un evento posterior trae la comision? ===")
by = defaultdict(list)
for ola in OLAS:
    for f in files(ola, "co/core_transacciones_cdc", ".jsonl"):
        for line in open(f, encoding="utf-8"):
            m = json.loads(line)
            if m.get("value") and m["value"].get("after"):
                by[m["key"]["trx_id"]].append(m["value"])
res = Counter()
for k, v in by.items():
    v = sorted({e["source"]["lsn"]: e for e in v}.values(), key=lambda e: e["source"]["lsn"])
    if any(e["after"]["comision"] is None for e in v):
        last = v[-1]["after"]
        res[("ultimo evento con comision" if last["comision"] is not None else "sigue nula", last["estado"])] += 1
print(res)
print("\n=== CO: montos sentinela (99999999, 9999999999, 1250000000) por estado final ===")
sent = Counter()
for k, v in by.items():
    last = max(v, key=lambda e: e["source"]["lsn"])["after"]
    if last["valor"] in ("99999999.00", "9999999999.00", "1250000000.00"):
        sent[(last["valor"], last["estado"])] += 1
print(sent)
print("FIN DETALLE")
