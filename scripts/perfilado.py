"""Perfilado exploratorio de la landing (Fase 1).

Solo biblioteca estandar para que corra rapido en cualquier entorno:
    python scripts/perfilado.py <landing_root> [archivo_salida]
    python scripts/perfilado.py dataset_pulso_ESENCIAL-2026 docs/detallado/perfilado_salida.txt

No es parte del pipeline: su objetivo es medir problemas de calidad antes de construir.
"""
import csv
import json
import os
import re
import sys
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation

ROOT = sys.argv[1] if len(sys.argv) > 1 else "dataset_pulso_ESENCIAL-2026"
OUT = sys.argv[2] if len(sys.argv) > 2 else None
if OUT:
    os.makedirs(os.path.dirname(OUT) or ".", exist_ok=True)
    sys.stdout = open(OUT, "w", encoding="utf-8", buffering=1)
else:
    sys.stdout.reconfigure(encoding="utf-8")


def progreso(msg):
    sys.stderr.write(f"[perfilado] {msg}\n")
    sys.stderr.flush()
OLAS = sorted(d for d in os.listdir(ROOT) if d.startswith("ola_"))


def h(t):
    progreso(t)
    print(f"\n{'=' * 80}\n{t}\n{'=' * 80}")


def pct(n, d):
    return f"{n} ({(100.0 * n / d if d else 0):.2f}%)"


def files(ola, rel, ext):
    base = os.path.join(ROOT, ola, "landing", rel)
    out = []
    for dp, _, fs in os.walk(base):
        for f in fs:
            if f.endswith(ext):
                out.append(os.path.join(dp, f))
    return sorted(out)


def dec(s):
    try:
        return Decimal(str(s))
    except (InvalidOperation, TypeError):
        return None


# ---------------------------------------------------------------- inventario
h("INVENTARIO DE ARCHIVOS")
for ola in OLAS:
    c = Counter()
    for dp, _, fs in os.walk(os.path.join(ROOT, ola)):
        for f in fs:
            rel = os.path.relpath(dp, os.path.join(ROOT, ola, "landing")).replace("\\", "/")
            c[rel.split("/")[0] + "/" + rel.split("/")[1] if "/" in rel else rel] += 1
    print(ola, dict(c))

# ---------------------------------------------------------------- catalogos
h("CATALOGOS")
prod_files = []
for ola in OLAS:
    prod_files += files(ola, "catalogos/productos", ".json")
print("versiones productos:", [os.path.basename(os.path.dirname(p)) for p in prod_files])
productos = json.load(open(prod_files[-1], encoding="utf-8"))["productos"]
taxo = [r["linea_negocio_corporativa"] for r in csv.DictReader(
    open(files(OLAS[0], "catalogos/taxonomia", ".csv")[0], encoding="utf-8"))]
canales = list(csv.DictReader(open(files(OLAS[0], "catalogos/canales", ".csv")[0], encoding="utf-8")))
print("productos:", len(productos), Counter(p["pais"] for p in productos))
print("taxonomia:", taxo)
print("lineas de producto que NO estan en taxonomia:",
      sorted({(p["pais"], p["linea_negocio"]) for p in productos if p["linea_negocio"] not in taxo}))
sku_dup = Counter(p["sku_origen"] for p in productos if p["sku_origen"])
print("sku_origen repetidos:", {k: v for k, v in sku_dup.items() if v > 1})
print("productos inactivos:", [(p["producto_cod"], p.get("vigente_desde"), p.get("vigente_hasta")) for p in productos if not p["activo"]])
print("limites raros (min>=max):", [(p["producto_cod"], p["limites"]) for p in productos if p["limites"]["monto_min"] >= p["limites"]["monto_max"]])
print("productos con 'prueba/test' en nombre:", [p["producto_cod"] for p in productos if re.search(r"prueba|test|demo", json.dumps(p), re.I)])
print("canales:", [(c["pais"], c["codigo_origen"], c["canal_homologado"]) for c in canales])

prod_co = {p["producto_cod"]: p for p in productos if p["pais"] == "CO"}
prod_mx_sku = defaultdict(list)
for p in productos:
    if p["pais"] == "MX":
        prod_mx_sku[p["sku_origen"]].append(p)
canal_co = {c["codigo_origen"] for c in canales if c["pais"] == "CO"}
canal_mx = {c["codigo_origen"] for c in canales if c["pais"] == "MX"}

# ---------------------------------------------------------------- CRM
h("CRM COMERCIOS")
import unicodedata


def norm_txt(s):
    s = unicodedata.normalize("NFKD", (s or "").strip()).encode("ascii", "ignore").decode()
    s = re.sub(r"[.,]", "", s.upper())
    return re.sub(r"\s+", " ", s).strip()


def norm_fecha(s):
    s = (s or "").strip()
    for fmt in ("%Y-%m-%d", "%Y%m%d", "%d/%m/%Y"):
        try:
            return datetime.strptime(s, fmt).date().isoformat()
        except ValueError:
            pass
    return "INVALIDA:" + s


def norm_crm(r):
    out = {c: norm_txt(r[c]) for c in r}
    out["fecha_afiliacion"] = norm_fecha(r["fecha_afiliacion"])
    out["documento_tributario"] = re.sub(r"[^0-9A-Z]", "", (r["documento_tributario"] or "").upper())
    out["actualizado_en"] = r["actualizado_en"]
    return out


snaps = []
for ola in OLAS:
    for f in files(ola, "crm/comercios", ".csv"):
        snaps.append((ola, re.search(r"snapshot_fecha=([\d-]+)", f).group(1), f))
crm_ids = defaultdict(set)
crm_last = {}
prev = None
cols_negocio = ["pais", "nombre_comercial", "documento_tributario", "segmento", "ciudad", "region", "estado", "plan_comision", "fecha_afiliacion"]
for ola, fecha, f in snaps:
    rows = list(csv.DictReader(open(f, encoding="utf-8")))
    dow = datetime.strptime(fecha, "%Y-%m-%d").strftime("%A")
    ids = Counter(r["comercio_id"] for r in rows)
    dups = {k: v for k, v in ids.items() if v > 1}
    print(f"\n[{ola}] snapshot {fecha} ({dow}) filas={len(rows)} ids_unicos={len(ids)} ids_duplicados={len(dups)}")
    print("  columnas:", list(rows[0].keys()))
    print("  pais:", Counter(r["pais"] for r in rows))
    print("  estado:", Counter(r["estado"] for r in rows))
    print("  segmento:", Counter(r["segmento"] for r in rows))
    print("  plan:", Counter(r["plan_comision"] for r in rows))
    fa = Counter("yyyy-MM-dd" if re.fullmatch(r"\d{4}-\d{2}-\d{2}", r["fecha_afiliacion"] or "") else
                 "yyyyMMdd" if re.fullmatch(r"\d{8}", r["fecha_afiliacion"] or "") else
                 f"otro:{r['fecha_afiliacion'][:12]}" for r in rows)
    print("  formato fecha_afiliacion:", fa.most_common(6))
    print("  nulos por columna:", {k: sum(1 for r in rows if not (r[k] or "").strip()) for k in rows[0] if sum(1 for r in rows if not (r[k] or "").strip())})
    test = [r for r in rows if re.search(r"prueba|test|demo|qa\b", (r["nombre_comercial"] or "") + " " + (r["segmento"] or ""), re.I)]
    print("  comercios con nombre/segmento de prueba:", len(test), [(r["comercio_id"], r["nombre_comercial"], r["segmento"], r["estado"]) for r in test[:8]])
    ws = sum(1 for r in rows for k in cols_negocio if r[k] != r[k].strip())
    print("  valores con espacios sobrantes:", ws)
    ciudades = Counter(r["ciudad"] for r in rows)
    norm = defaultdict(set)
    for c in ciudades:
        norm[re.sub(r"\W", "", c.lower())].add(c)
    print("  ciudades con variantes de escritura:", {k: v for k, v in norm.items() if len(v) > 1})
    print("  formatos documento_tributario:", Counter(re.sub(r"[A-Z]", "A", re.sub(r"\d", "9", r["documento_tributario"].strip())) for r in rows).most_common(6))
    # duplicados dentro del snapshot: que difiere
    grp = defaultdict(list)
    for r in rows:
        grp[r["comercio_id"]].append(r)
    dd = Counter()
    for k, v in grp.items():
        if len(v) > 1:
            if len({tuple(x.values()) for x in v}) == 1:
                dd["identicas"] += 1
            else:
                difc = tuple(c for c in v[0] if len({x[c] for x in v}) > 1)
                dd[difc] += 1
                same_norm = len({tuple(norm_crm(x).values()) for x in v}) == 1
                dd["  -> iguales tras normalizar" if same_norm else "  -> distintas tras normalizar"] += 1
    if dd:
        print("  duplicados: que columnas difieren:", dict(dd))
    cur = {}
    for k, v in grp.items():
        cur[k] = max(v, key=lambda x: x["actualizado_en"])  # criterio tentativo: el mas reciente
        crm_ids[v[0]["pais"]].add(k)
    if prev is not None:
        nuevos = set(cur) - set(prev)
        bajas = set(prev) - set(cur)
        cambio_raw = Counter()
        cambio_norm = Counter()
        ts_sin_cambio = cambio_sin_ts = solo_ruido = reales = 0
        for k in set(cur) & set(prev):
            a, b = prev[k], cur[k]
            na, nb = norm_crm(a), norm_crm(b)
            diff_raw = [c for c in cols_negocio if a[c] != b[c]]
            diff_norm = [c for c in cols_negocio if na[c] != nb[c]]
            for c in diff_raw:
                cambio_raw[c] += 1
            for c in diff_norm:
                cambio_norm[c] += 1
            if diff_raw and not diff_norm:
                solo_ruido += 1
            if diff_norm:
                reales += 1
            if a["actualizado_en"] != b["actualizado_en"] and not diff_norm:
                ts_sin_cambio += 1
            if diff_norm and a["actualizado_en"] == b["actualizado_en"]:
                cambio_sin_ts += 1
        print(f"  vs anterior: nuevos={len(nuevos)} desaparecen={len(bajas)}")
        print(f"    cambios crudos por columna={dict(cambio_raw)}")
        print(f"    cambios reales (normalizados)={dict(cambio_norm)}; comercios con cambio real={reales}; solo ruido de formato={solo_ruido}")
        print(f"    actualizado_en cambia sin cambio real={ts_sin_cambio}; cambio real sin cambiar actualizado_en={cambio_sin_ts}")
    prev = cur
    crm_last.update(cur)
all_crm = set().union(*crm_ids.values())

# ---------------------------------------------------------------- COLOMBIA
h("COLOMBIA CDC")
ev = []
bad_json = Counter()
for ola in OLAS:
    for f in files(ola, "co/core_transacciones_cdc", ".jsonl"):
        carga = re.search(r"fecha_carga=([\d-]+)", f).group(1)
        for i, line in enumerate(open(f, encoding="utf-8")):
            line = line.strip()
            if not line:
                bad_json["linea vacia"] += 1
                continue
            try:
                m = json.loads(line)
            except json.JSONDecodeError:
                bad_json["json invalido"] += 1
                if bad_json["json invalido"] <= 3:
                    print("  ejemplo json invalido:", f[-40:], line[:160])
                continue
            m["_ola"], m["_carga"], m["_file"] = ola, carga, os.path.basename(f)
            ev.append(m)
N = len(ev)
print("eventos:", N, "por ola:", Counter(e["_ola"] for e in ev), "lineas malas:", dict(bad_json))
print("claves de envoltorio:", Counter(tuple(sorted(e.keys())) for e in ev).most_common(3))
tomb = [e for e in ev if e.get("value") is None]
print("tombstones (value null):", pct(len(tomb), N))
val = [e for e in ev if e.get("value") is not None]
print("op:", Counter(e["value"].get("op") for e in val))
print("source.snapshot:", Counter(e["value"]["source"].get("snapshot") for e in val))
print("topic:", Counter(e.get("topic") for e in ev))
print("source.table:", Counter(e["value"]["source"].get("table") for e in val))
kloc = Counter((e["topic"], e["partition"], e["offset"]) for e in ev)
print("duplicados exactos por (topic,partition,offset):", pct(sum(v - 1 for v in kloc.values() if v > 1), N))
klsn = Counter((e["key"]["trx_id"] if e.get("key") else None, e["value"]["source"]["lsn"]) for e in val)
print("duplicados por (trx_id,lsn):", pct(sum(v - 1 for v in klsn.values() if v > 1), len(val)))
key_vs_after = sum(1 for e in val if e["value"].get("after") and e["key"]["trx_id"] != e["value"]["after"]["trx_id"])
print("key.trx_id distinto de after.trx_id:", key_vs_after)

after = [e for e in val if e["value"].get("after")]
fields = Counter()
for e in after:
    fields[tuple(sorted(e["value"]["after"].keys()))] += 1
print("esquemas de after:", len(fields))
for k, v in fields.most_common():
    print("  ", v, k)
dels = [e for e in val if e["value"]["op"] == "d"]
print("borrados:", len(dels), "ejemplo before:", dels[0]["value"]["before"] if dels else None, "after:", dels[0]["value"].get("after") if dels else None)

def tipo(v):
    return type(v).__name__

A = [e["value"]["after"] for e in after]
print("tipo fecha_trx:", Counter(tipo(a.get("fecha_trx")) for a in A))
ft_fmt = Counter()
ft_bad = []
for a in A:
    v = a.get("fecha_trx")
    s = str(v)
    if isinstance(v, int) and len(s) == 14:
        try:
            datetime.strptime(s, "%Y%m%d%H%M%S")
            ft_fmt["int yyyyMMddHHmmss valido"] += 1
        except Exception:
            ft_fmt["int 14 invalido"] += 1
            ft_bad.append(v)
    else:
        ft_fmt[f"{tipo(v)} len={len(s)}"] += 1
        ft_bad.append(v)
print("formato fecha_trx:", dict(ft_fmt), "ejemplos:", ft_bad[:8])

# fecha_trx vs created_at (UTC) -> deberia ser created_at - 5h
off = Counter()
for a in A:
    try:
        ft = datetime.strptime(str(a["fecha_trx"]), "%Y%m%d%H%M%S")
        ca = datetime.fromtimestamp(a["created_at"] / 1e6, tz=timezone.utc).replace(tzinfo=None)
        off[round((ft - ca).total_seconds() / 3600, 1)] += 1
    except Exception:
        off["no comparable"] += 1
print("diferencia horas fecha_trx - created_at(UTC):", off.most_common(8))
print("tipo valor:", Counter(tipo(a.get("valor")) for a in A), "tipo comision:", Counter(tipo(a.get("comision")) for a in A))
vfmt = Counter()
for a in A:
    s = str(a.get("valor"))
    vfmt["ok" if re.fullmatch(r"-?\d+\.\d{2}", s) else f"raro:{s[:15]}"] += 1
print("formato valor:", vfmt.most_common(10))
cfmt = Counter("ok" if re.fullmatch(r"-?\d+\.\d{2}", str(a.get("comision"))) else f"raro:{str(a.get('comision'))[:15]}" for a in A)
print("formato comision:", cfmt.most_common(10))
print("moneda:", Counter(a.get("moneda") for a in A))
print("estado:", Counter(a.get("estado") for a in A))
print("codigo_respuesta x estado:", Counter((a.get("estado"), a.get("codigo_respuesta")) for a in A).most_common(12))
print("canal_cod:", Counter(a.get("canal_cod") for a in A), "no en catalogo:", sum(1 for a in A if str(a.get("canal_cod")) not in canal_co))
print("producto_cod fuera de catalogo CO:", Counter(a.get("producto_cod") for a in A if a.get("producto_cod") not in prod_co))
print("comercio_id no presente en ningun snapshot CRM:", pct(len({a["comercio_id"] for a in A} - {int(x) for x in crm_ids["CO"]}), len({a["comercio_id"] for a in A})),
      sorted({a["comercio_id"] for a in A} - {int(x) for x in crm_ids["CO"]})[:10])
print("comercio_id que esta en CRM como MX:", len({str(a["comercio_id"]) for a in A} & crm_ids["MX"]))
print("documento_cliente no nulo:", pct(sum(1 for a in A if a.get("documento_cliente")), len(A)))

neg = fuera = cero = 0
com_mismatch = Counter()
for a in A:
    v = dec(a.get("valor"))
    p = prod_co.get(a.get("producto_cod"))
    if v is None or p is None:
        continue
    if v < 0:
        neg += 1
    if v == 0:
        cero += 1
    if not (Decimal(str(p["limites"]["monto_min"])) <= v <= Decimal(str(p["limites"]["monto_max"]))):
        fuera += 1
    c = dec(a.get("comision"))
    exp = (Decimal(str(p["comision"]["valor"])) if p["comision"]["tipo"] == "FIJA"
           else (v * Decimal(str(p["comision"]["valor"])) / 100).quantize(Decimal("0.01")))
    if c is not None and abs(c - exp) > Decimal("0.01"):
        com_mismatch[a["estado"]] += 1
print(f"valor negativo={neg} valor cero={cero} fuera de limites catalogo={pct(fuera, len(A))}")
print("comision distinta a la esperada por catalogo (por estado):", dict(com_mismatch))

# orden de cambios por trx
by = defaultdict(list)
for e in val:
    by[e["key"]["trx_id"]].append(e)
print("trx_id distintos:", len(by), "eventos por trx:", Counter(min(len(v), 6) for v in by.values()))
seq = Counter()
lsn_vs_kafka = lsn_vs_off = lsn_vs_upd = 0
multi = 0
sin_create = 0
for k, v in by.items():
    vv = sorted({(e["value"]["source"]["lsn"], e["value"]["op"], (e["value"].get("after") or {}).get("estado")) for e in v})
    seq[" > ".join(f"{o}:{s}" for _, o, s in vv)] += 1
    if not any(e["value"]["op"] in ("c", "r") for e in v):
        sin_create += 1
    if len(v) > 1:
        multi += 1
        by_lsn = [e["value"]["source"]["lsn"] for e in sorted(v, key=lambda e: e["value"]["source"]["lsn"])]
        by_k = [e["value"]["source"]["lsn"] for e in sorted(v, key=lambda e: (e["kafka_ts"], e["value"]["source"]["lsn"]))]
        by_o = [e["value"]["source"]["lsn"] for e in sorted(v, key=lambda e: (e["partition"], e["offset"]))]
        by_u = [e["value"]["source"]["lsn"] for e in sorted(v, key=lambda e: ((e["value"].get("after") or {}).get("updated_at") or 0, e["value"]["source"]["lsn"]))]
        lsn_vs_kafka += by_lsn != by_k
        lsn_vs_off += by_lsn != by_o
        lsn_vs_upd += by_lsn != by_u
print("secuencias de estados mas comunes (ordenado por lsn):")
for s, c in seq.most_common(20):
    print(f"   {c:7d}  {s}")
print(f"trx con >1 evento={multi}; orden kafka_ts != lsn: {lsn_vs_kafka}; orden offset != lsn: {lsn_vs_off}; orden updated_at != lsn: {lsn_vs_upd}")
print("trx sin evento de creacion:", sin_create)
parts = defaultdict(set)
for e in ev:
    k = e["key"]["trx_id"] if e.get("key") else None
    parts[k].add(e["partition"])
print("trx en mas de una particion:", sum(1 for v in parts.values() if len(v) > 1))
progreso("detalle adicional CO")
print("\n-- detalle adicional CO --")
print("comercios CO sin CRM (todos):", sorted({a["comercio_id"] for a in A} - {int(x) for x in crm_ids["CO"]}))
print("eventos de comercios 9999xxxx:", Counter((a["comercio_id"], a["producto_cod"]) for a in A if str(a["comercio_id"]).startswith("9999")))
print("TST-001 por comercio:", Counter(a["comercio_id"] for a in A if a["producto_cod"] == "TST-001"))
print("comision null por (op, estado, producto):", Counter((e["value"]["op"], e["value"]["after"]["estado"], e["value"]["after"]["producto_cod"]) for e in after if e["value"]["after"].get("comision") is None).most_common(10))
print("valor cero por producto/estado:", Counter((a["producto_cod"], a["estado"]) for a in A if dec(a["valor"]) == 0).most_common(10))
fl = Counter()
for a in A:
    p = prod_co.get(a["producto_cod"])
    v = dec(a["valor"])
    if p and v is not None and not (Decimal(str(p["limites"]["monto_min"])) <= v <= Decimal(str(p["limites"]["monto_max"]))):
        fl[(a["producto_cod"], a["estado"], str(v))] += 1
print("fuera de limites (producto, estado, valor):", fl.most_common(20))

# estado final por lsn (dedup por lsn)
final = {}
for k, v in by.items():
    last = max(v, key=lambda e: e["value"]["source"]["lsn"])
    final[k] = last
print("estado final por lsn:", Counter((f["value"]["op"], (f["value"].get("after") or {}).get("estado")) for f in final.values()))
# borrados: estado anterior y llegada
dk = Counter()
for k, f in final.items():
    if f["value"]["op"] == "d":
        prev_ev = sorted([e for e in by[k] if e["value"]["op"] != "d"], key=lambda e: e["value"]["source"]["lsn"])
        st = prev_ev[-1]["value"]["after"]["estado"] if prev_ev else None
        dk[(st, f["_ola"])] += 1
print("borrados: (estado previo, ola del borrado):", dict(dk))
# tombstones: corresponden a borrados?
tomb_keys = Counter((e["key"] or {}).get("trx_id") in {k for k, f in final.items() if f["value"]["op"] == "d"} for e in tomb)
print("tombstones cuyo trx_id tiene borrado:", dict(tomb_keys))
# eventos fuera de orden: actualizaciones que llegan en archivo anterior al create?
ooo = 0
for k, v in by.items():
    cr = [e for e in v if e["value"]["op"] == "c"]
    if cr:
        c0 = min(cr, key=lambda e: e["value"]["source"]["lsn"])
        if any(e["value"]["source"]["lsn"] > c0["value"]["source"]["lsn"] and (e["_carga"], e["_file"]) < (c0["_carga"], c0["_file"]) for e in v):
            ooo += 1
print("trx con eventos posteriores (lsn) que llegaron en un archivo anterior al create:", ooo)
noc = [k for k, v in by.items() if not any(e["value"]["op"] == "c" for e in v)]
print("trx sin create, detalle:", [(k, [(e["value"]["op"], (e["value"].get("after") or {}).get("estado"), e["_ola"], e["_file"]) for e in by[k]]) for k in noc])
# u:APROBADA > u:APROBADA: que cambia?
chg = Counter()
for k, v in by.items():
    vs = sorted({e["value"]["source"]["lsn"]: e for e in v}.values(), key=lambda e: e["value"]["source"]["lsn"])
    for x, y in zip(vs, vs[1:]):
        ax, ay = x["value"].get("after") or {}, y["value"].get("after") or {}
        if ax and ay and ax.get("estado") == ay.get("estado"):
            chg[tuple(c for c in ax if ax[c] != ay.get(c) and c != "updated_at")] += 1
print("cambios entre eventos con mismo estado (columnas que cambian):", chg.most_common(10))
# updated_at < created_at, o ts_ms vs lsn
print("updated_at < created_at:", sum(1 for a in A if a["updated_at"] < a["created_at"]))
# fecha negocio CO: transacciones cerca de medianoche cuya fecha UTC difiere
print("trx con fecha local != fecha UTC (efecto zona horaria):",
      pct(sum(1 for a in A if datetime.fromtimestamp(a["created_at"] / 1e6, tz=timezone.utc).date().isoformat().replace("-", "") != str(a["fecha_trx"])[:8]), len(A)))
# ola 2: trx de junio que cambian (correcciones tardias)
late_trx = {k for k, v in by.items() if any(e["_ola"] != OLAS[0] for e in v) and any(e["_ola"] == OLAS[0] for e in v)}
print("trx con eventos en ambas olas:", len(late_trx))
late_dates = Counter()
for k in late_trx:
    a0 = next((e["value"]["after"] for e in by[k] if e["value"].get("after")), None)
    if a0:
        late_dates[str(a0["fecha_trx"])[:8]] += 1
print("fechas de negocio afectadas por eventos de ola_2 sobre trx de ola_1:", sorted(late_dates.items()))
# llegada tardia: eventos de ola_2 para trx con fecha de junio
late = Counter()
for e in after:
    if e["_ola"] != OLAS[0]:
        ft = str(e["value"]["after"].get("fecha_trx"))[:6]
        late[(ft, e["value"]["op"], e["value"]["after"].get("estado"))] += 1
print("ola_2 por (mes fecha_trx, op, estado):", sorted(late.items()))
lag = Counter()
for e in after:
    try:
        ft = datetime.strptime(str(e["value"]["after"]["fecha_trx"]), "%Y%m%d%H%M%S")
        carga = datetime.strptime(e["_carga"], "%Y-%m-%d")
        d = (carga.date() - ft.date()).days
        lag["<0" if d < 0 else ("0-1" if d <= 1 else ("2-7" if d <= 7 else ">7"))] += 1
    except Exception:
        pass
print("dias entre fecha_trx y fecha_carga:", dict(lag))
dias = Counter(str(a.get("fecha_trx"))[:8] for a in A if a.get("estado") and len(str(a.get("fecha_trx"))) == 14)
print("eventos por dia fecha_trx:", sorted(dias.items()))
print("archivos por fecha_carga:", sorted(Counter(e["_carga"] for e in ev).items()))

# ---------------------------------------------------------------- MEXICO
h("MEXICO")
def pfh(s):
    try:
        return datetime.strptime(s or "", "%d/%m/%Y %H:%M:%S")
    except ValueError:
        return None


MX_COLS = ["ID_OPERACION", "FOLIO", "ID_COMERCIO", "SKU", "CANAL", "MONTO", "COMISION", "ESTATUS", "FECHA_HORA", "FECHA_ACT", "REFERENCIA"]
mx = []
for ola in OLAS:
    for f in files(ola, "mx/plataforma_transacciones", ".csv"):
        carga = re.search(r"fecha_carga=([\d-]+)", f).group(1)
        rawb = open(f, "rb").read()
        flags = []
        if rawb.startswith(b"\xef\xbb\xbf"):
            flags.append("BOM")
        if b"\r\n" in rawb:
            flags.append("CRLF")
        try:
            raw = rawb.decode("utf-8-sig")
        except UnicodeDecodeError:
            raw = rawb.decode("latin-1")
            flags.append("NO-UTF8")
        lines = raw.splitlines()
        header = lines[0]
        body = [l for l in lines[1:] if l.strip()]
        trl = [l for l in body if l.startswith("TRL")]
        data = [l for l in body if not l.startswith("TRL")]
        rows = list(csv.DictReader([header] + data, delimiter=";"))
        extra = corta = 0
        for r in rows:
            if None in r:
                extra += 1
                r.pop(None)
            for k in list(r):
                if r[k] is None:
                    corta += 1
                    r[k] = ""
            for k in MX_COLS:
                r.setdefault(k, "")
        if extra:
            flags.append(f"filas_con_columnas_extra={extra}")
        if corta:
            flags.append(f"campos_faltantes={corta}")
        suma = sum((dec(r["MONTO"]) or Decimal(0)) for r in rows)
        t = trl[-1].split(";") if trl else None
        estado_trl = "SIN TRL"
        if t and (len(t) < 3 or not re.fullmatch(r"\d+", t[1].strip())):
            estado_trl = f"TRL ilegible {t}"
            t = None
        if t:
            ok_c = int(t[1]) == len(rows)
            ok_s = dec(t[2]) == suma
            estado_trl = "OK" if ok_c and ok_s else f"DIFF conteo {t[1]} vs {len(rows)} suma {t[2]} vs {suma}"
        dias_op = Counter((r["FECHA_HORA"] or "")[:10] for r in rows)
        if header.split(";") != MX_COLS:
            flags.append(f"HEADER={header}")
        if trl and not lines[-1].startswith("TRL"):
            flags.append("TRL no es ultima linea")
        if len(trl) > 1:
            flags.append(f"{len(trl)} TRL")
        print(f"[{ola}] {carga} {os.path.basename(f)} filas={len(rows)} trl={estado_trl} dias_FECHA_HORA={dict(dias_op)} {' '.join(flags)}")
        for r in rows:
            r["_ola"], r["_carga"], r["_file"] = ola, carga, os.path.basename(f)
        mx += rows
M = len(mx)
print("\nfilas MX:", M)
cols = Counter(len(r) for r in mx)
print("columnas por fila:", cols)
print("ESTATUS:", Counter(r["ESTATUS"] for r in mx))
print("CANAL:", Counter(r["CANAL"] for r in mx), "no en catalogo:", sum(1 for r in mx if r["CANAL"] not in canal_mx))
idf = Counter("MX-NNNNNN" if re.fullmatch(r"MX-\d{6}", r["ID_COMERCIO"] or "") else
              "solo digitos" if re.fullmatch(r"\d+", r["ID_COMERCIO"] or "") else f"otro:{r['ID_COMERCIO']}" for r in mx)
print("formato ID_COMERCIO:", idf.most_common(10))
def mx_id(s):
    m = re.search(r"(\d+)$", s or "")
    return str(int(m.group(1))) if m else None
mx_com = {mx_id(r["ID_COMERCIO"]) for r in mx}
print("comercios MX no presentes en CRM:", pct(len(mx_com - crm_ids["MX"]), len(mx_com)), sorted(mx_com - crm_ids["MX"], key=str)[:10])
print("SKU fuera de catalogo:", Counter(r["SKU"] for r in mx if r["SKU"] not in prod_mx_sku))
print("SKU ambiguos (>1 producto):", Counter(r["SKU"] for r in mx if len(prod_mx_sku.get(r["SKU"], [])) > 1))
fh = Counter()
for r in mx:
    for c in ("FECHA_HORA", "FECHA_ACT"):
        s = r[c] or ""
        try:
            datetime.strptime(s, "%d/%m/%Y %H:%M:%S")
            fh[(c, "ok")] += 1
        except ValueError:
            fh[(c, f"raro:{s[:20]}")] += 1
print("formato fechas:", fh.most_common(12))
mfmt = Counter("ok" if re.fullmatch(r"-?\d+\.\d{1,2}|-?\d+", r["MONTO"] or "") else f"raro:{r['MONTO'][:15]}" for r in mx)
print("formato MONTO:", mfmt.most_common(10))
cfmt = Counter("ok" if re.fullmatch(r"-?\d+\.\d{1,2}|-?\d+", r["COMISION"] or "") else f"raro:{r['COMISION'][:15]}" for r in mx)
print("formato COMISION:", cfmt.most_common(10))
print("nulos:", {c: sum(1 for r in mx if not (r[c] or "").strip()) for c in mx[0] if not c.startswith("_") and sum(1 for r in mx if not (r[c] or "").strip())})
fuera = 0
com_mm = Counter()
for r in mx:
    ps = prod_mx_sku.get(r["SKU"], [])
    act = [p for p in ps if p["activo"]] or ps
    v = dec(r["MONTO"])
    if not act or v is None:
        continue
    p = act[0]
    if not (Decimal(str(p["limites"]["monto_min"])) <= v <= Decimal(str(p["limites"]["monto_max"]))):
        fuera += 1
    c = dec(r["COMISION"])
    exp = (Decimal(str(p["comision"]["valor"])) if p["comision"]["tipo"] == "FIJA"
           else (v * Decimal(str(p["comision"]["valor"])) / 100).quantize(Decimal("0.01")))
    if c is not None and abs(c - exp) > Decimal("0.01"):
        com_mm[r["ESTATUS"]] += 1
print("MONTO fuera de limites:", pct(fuera, M), "comision distinta a catalogo:", dict(com_mm))
ops = defaultdict(list)
for r in mx:
    ops[r["ID_OPERACION"]].append(r)
print("ID_OPERACION distintos:", len(ops), "apariciones por id:", Counter(min(len(v), 5) for v in ops.values()))
same_file_dup = sum(1 for v in ops.values() if len(v) != len({x["_file"] for x in v}))
print("ids repetidos dentro del mismo archivo:", same_file_dup)
exact_dup = sum(1 for v in ops.values() if len(v) > 1 and len({tuple((k, x[k]) for k in x if not k.startswith("_")) for x in v}) == 1)
print("ids repetidos con fila identica:", exact_dup)
trans = Counter()
fh_change = 0
other_change = Counter()
for k, v in ops.items():
    if len(v) > 1:
        v = sorted(v, key=lambda x: (x["_carga"], pfh(x["FECHA_ACT"]) or datetime.min))
        trans[" > ".join(x["ESTATUS"] for x in v)] += 1
        if len({x["FECHA_HORA"] for x in v}) > 1:
            fh_change += 1
        for c in ("MONTO", "COMISION", "ID_COMERCIO", "SKU", "CANAL", "FOLIO"):
            if len({x[c] for x in v}) > 1:
                other_change[c] += 1
print("transiciones de ESTATUS para ids repetidos:", trans.most_common(15))
print("ids repetidos con FECHA_HORA distinta:", fh_change, "otros campos que cambian:", dict(other_change))
lag = Counter()
for r in mx:
    try:
        d = (datetime.strptime(r["_carga"], "%Y-%m-%d").date() - datetime.strptime(r["FECHA_HORA"][:10], "%d/%m/%Y").date()).days
        lag[d if d <= 3 else ">3"] += 1
    except ValueError:
        lag["no parse"] += 1
print("dias entre FECHA_HORA y fecha_carga:", sorted(lag.items(), key=str))
print("ola_2 por mes FECHA_HORA:", Counter(r["FECHA_HORA"][3:10] for r in mx if r["_ola"] != OLAS[0]))
dias = Counter(r["FECHA_HORA"][6:10] + r["FECHA_HORA"][3:5] + r["FECHA_HORA"][0:2] for r in mx)
print("filas por dia FECHA_HORA:", sorted(dias.items()))
print("referencias/PII ejemplo largo:", Counter(len(r["REFERENCIA"] or "") for r in mx).most_common(5))

progreso("detalle adicional MX")
print("\n-- detalle adicional MX --")
print("comercios MX sin CRM (todos):", sorted(mx_com - crm_ids["MX"], key=lambda x: int(x) if x else -1))
print("filas de comercios MX sin CRM:", pct(sum(1 for r in mx if mx_id(r["ID_COMERCIO"]) not in crm_ids["MX"]), M))
print("IDs 9999 o SKU de prueba:", Counter((r["ID_COMERCIO"], r["SKU"]) for r in mx if "999" in (r["ID_COMERCIO"] or "")[:6] or r["SKU"] not in prod_mx_sku).most_common(10))
print("SKU 400203 por mes:", Counter(r["FECHA_HORA"][3:10] for r in mx if r["SKU"] == "400203"))
dias_arch = sorted({re.search(r"trx_mx_(\d{8})", r["_file"]).group(1) for r in mx})
d0, d1 = datetime.strptime(dias_arch[0], "%Y%m%d"), datetime.strptime(dias_arch[-1], "%Y%m%d")
faltan = [(d0 + timedelta(days=i)).strftime("%Y%m%d") for i in range((d1 - d0).days + 1) if (d0 + timedelta(days=i)).strftime("%Y%m%d") not in dias_arch]
print("dias de operacion sin archivo:", faltan)
arch_dia = Counter(re.search(r"trx_mx_(\d{8})", r["_file"]).group(1) for r in mx)
print("archivos repetidos por dia de operacion:", Counter(
    (re.search(r"trx_mx_(\d{8})", f).group(1)) for ola in OLAS for f in files(ola, "mx/plataforma_transacciones", ".csv")).most_common(3))
print("ESTATUS final (ultima aparicion por carga):", Counter(sorted(v, key=lambda x: x["_carga"])[-1]["ESTATUS"] for v in ops.values()))
print("FECHA_HORA vs archivo (fila fuera del dia del archivo):", sum(1 for r in mx if r["FECHA_HORA"][6:10] + r["FECHA_HORA"][3:5] + r["FECHA_HORA"][0:2] != re.search(r"trx_mx_(\d{8})", r["_file"]).group(1)))
print("FECHA_ACT < FECHA_HORA:", sum(1 for r in mx if pfh(r["FECHA_ACT"]) and pfh(r["FECHA_HORA"]) and pfh(r["FECHA_ACT"]) < pfh(r["FECHA_HORA"])))
print("CANCELADA: dias entre FECHA_HORA y FECHA_ACT:", Counter(
    (pfh(r["FECHA_ACT"]).date() - pfh(r["FECHA_HORA"]).date()).days
    for r in mx if r["ESTATUS"] == "CANCELADA" and pfh(r["FECHA_ACT"]) and pfh(r["FECHA_HORA"])).most_common(10))
print("FIN PERFILADO")
progreso("FIN")
