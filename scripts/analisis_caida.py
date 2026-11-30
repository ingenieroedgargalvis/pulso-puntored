"""R1.5 c): que paso el dia de mayor caida en CO. Compara el dia contra el promedio de los otros dias
del mismo dia de la semana por hora, canal, producto y comercio (estado vigente por lsn).

    python scripts/analisis_caida.py dataset_pulso_ESENCIAL-2026 2026-07-07 docs/detallado/analisis_caida.txt
"""
import json
import os
import sys
from collections import Counter, defaultdict
from datetime import date

ROOT, DIA, OUT = sys.argv[1], sys.argv[2], sys.argv[3]
sys.stdout = open(OUT, "w", encoding="utf-8")
by = defaultdict(dict)
for ola in sorted(d for d in os.listdir(ROOT) if d.startswith("ola_")):
    for dp, _, fs in os.walk(os.path.join(ROOT, ola, "landing", "co", "core_transacciones_cdc")):
        for f in fs:
            for line in open(os.path.join(dp, f), encoding="utf-8"):
                m = json.loads(line)
                if m.get("value") and m["value"].get("after"):
                    by[m["key"]["trx_id"]][m["value"]["source"]["lsn"]] = m["value"]["after"]
trx = [v[max(v)] for v in by.values()]
objetivo = date.fromisoformat(DIA)
mismos = defaultdict(list)
for a in trx:
    s = str(a["fecha_trx"])
    d = date(int(s[:4]), int(s[4:6]), int(s[6:8]))
    if d.weekday() == objetivo.weekday() and a["comercio_id"] < 99990000:
        mismos[d].append(a)
otros = [d for d in mismos if d != objetivo]
print(f"dia {DIA} ({objetivo.strftime('%A')}): {len(mismos[objetivo])} trx; otros {len(otros)} dias: "
      f"{[len(mismos[d]) for d in sorted(otros)]}")


def comparar(nombre, clave):
    dia = Counter(clave(a) for a in mismos[objetivo])
    ref = Counter()
    for d in otros:
        ref.update(clave(a) for a in mismos[d])
    print(f"\n== por {nombre} (dia vs promedio otros) ==")
    for k in sorted(set(dia) | set(ref), key=lambda x: str(x)):
        p = ref[k] / len(otros)
        print(f"  {str(k):>12}: {dia[k]:6d} vs {p:8.1f}  ({(dia[k] - p) / p * 100 if p else 0:+.0f}%)")


comparar("hora", lambda a: str(a["fecha_trx"])[8:10])
comparar("canal", lambda a: a["canal_cod"])
comparar("producto", lambda a: a["producto_cod"])
comparar("estado", lambda a: a["estado"])
top = Counter(a["comercio_id"] for d in otros for a in mismos[d]).most_common(10)
print("\n== top comercios (promedio otros vs dia) ==")
for c, n in top:
    print(f"  {c}: {n / len(otros):.1f} vs {sum(1 for a in mismos[objetivo] if a['comercio_id'] == c)}")
