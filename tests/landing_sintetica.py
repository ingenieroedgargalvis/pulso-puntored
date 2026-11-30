"""Landing sintetica de dos olas que reproduce los casos borde del perfilado (HALLAZGOS_CALIDAD.md).

Cada transaccion esta pensada para un caso; ESPERADO describe el resultado correcto en silver.
"""
import json
import os
from datetime import datetime, timedelta, timezone

# --------------------------------------------------------------------------------------------- catalogos
PRODUCTOS = {"version": "2026-06-01", "generado_por": "pruebas", "productos": [
    {"producto_cod": "RCD-ENE", "pais": "CO", "sku_origen": None, "nombre": "Recaudo energia",
     "linea_negocio": "Recaudos", "categoria": "Servicios", "aliado": "x",
     "comision": {"tipo": "FIJA", "valor": 380}, "limites": {"monto_min": 1000, "monto_max": 5000000},
     "activo": True, "vigente_desde": "2024-01-01"},
    {"producto_cod": "RCG-MOV-A", "pais": "CO", "sku_origen": None, "nombre": "Recarga A",
     "linea_negocio": "Recargas", "categoria": "Movil", "aliado": "x",
     "comision": {"tipo": "PORCENTAJE", "valor": 5.0}, "limites": {"monto_min": 1000, "monto_max": 200000},
     "activo": True, "vigente_desde": "2024-01-01"},
    {"producto_cod": "MX-300101", "pais": "MX", "sku_origen": "300101", "nombre": "Tiempo aire X",
     "linea_negocio": "Recargas Tiempo Aire", "categoria": "Movil", "aliado": "x",
     "comision": {"tipo": "PORCENTAJE", "valor": 5.0}, "limites": {"monto_min": 10, "monto_max": 1000},
     "activo": True, "vigente_desde": "2025-03-01"},
    {"producto_cod": "MX-400203", "pais": "MX", "sku_origen": "400203", "nombre": "TV e internet",
     "linea_negocio": "Pago de Servicios", "categoria": "Telecom", "aliado": "x",
     "comision": {"tipo": "FIJA", "valor": 9.0}, "limites": {"monto_min": 10, "monto_max": 20000},
     "activo": True, "vigente_desde": "2025-03-01"},
    {"producto_cod": "MX-400203-OLD", "pais": "MX", "sku_origen": "400203", "nombre": "TV de paga",
     "linea_negocio": "Telecomunicaciones", "categoria": "Telecom", "aliado": "x",
     "comision": {"tipo": "FIJA", "valor": 6.0}, "limites": {"monto_min": 10, "monto_max": 20000},
     "activo": False, "vigente_desde": "2023-01-01", "vigente_hasta": "2025-02-28"},
]}
CANALES = ("pais,codigo_origen,canal_homologado,descripcion\nCO,1,POS,Terminal\nCO,2,APP,App\n"
           "MX,TPV,POS,Terminal\nMX,APP,APP,App\n")
TAXONOMIA = ("linea_negocio_corporativa,descripcion\nRecaudos,x\nRecargas,x\nCorresponsalia bancaria,x\n"
             "Pines y entretenimiento,x\nGiros,x\nSeguros,x\nMovilidad,x\n")

CRM_ENCABEZADO = "comercio_id,pais,nombre_comercial,documento_tributario,segmento,ciudad,region,estado,plan_comision,fecha_afiliacion,actualizado_en"


def _crm(filas):
    return CRM_ENCABEZADO + "\n" + "\n".join(filas) + "\n"


CRM_OLA1 = _crm([
    "10000001,CO,Tienda Uno,865553463-8,Tienda de barrio,Bogota D.C.,Bogota D.C.,ACTIVO,PLAN_BASICO,2023-01-07,2023-01-07 18:17:23",
    "10000001,CO,Tienda Uno,865553463-8,Tienda de barrio,Bogota D.C.,Bogota D.C.,ACTIVO,PLAN_BASICO,2023-01-07,2023-01-07 18:17:23",
    "4001,MX,Abarrotes Uno,NFK180325J4F,Abarrotes,Ciudad de Mexico,CDMX,ACTIVO,PLAN_PLUS,2024-09-06,2024-09-06 12:11:29",
    "4002,MX,Farmacia Dos,QAX201221A55,Farmacia,Merida,Yucatan,ACTIVO,PLAN_PLUS,20230907,2023-09-07 15:08:32",
])
# Ola 2: ruido de formato en 10000001 (alias de ciudad, NIT sin DV) y un comercio nuevo (10000009).
CRM_OLA2 = _crm([
    "10000001,CO,TIENDA UNO,865553463,Tienda de barrio,BOGOTA,Bogota D.C.,ACTIVO,PLAN_BASICO,07/01/2023,2023-01-07 18:17:23",
    "4001,MX,Abarrotes Uno,NFK180325J4F,Abarrotes,CDMX,CDMX,ACTIVO,PLAN_PLUS,2024-09-06,2024-09-06 12:11:29",
    # Cambio REAL de 4002 (estado) con actualizado_en entre snapshots -> nueva version SCD2 desde 2026-06-20 10:00.
    "4002,MX,Farmacia Dos,QAX201221A55,Farmacia,Merida,Yucatan,SUSPENDIDO,PLAN_PLUS,2023-09-07,2026-06-20 10:00:00",
    "10000009,CO,Tienda Nueva,900000001-1,Minimercado,Cali,Valle del Cauca,ACTIVO,PLAN_BASICO,2026-06-28,2026-06-28 10:00:00",
])


# --------------------------------------------------------------------------------------------- CDC Colombia
def _micros_utc(local_co: datetime) -> int:
    return int((local_co + timedelta(hours=5)).replace(tzinfo=timezone.utc).timestamp() * 1_000_000)


def evento(trx, lsn, op, estado=None, valor="10000.00", comision="380.00", fecha="20260601100000",
           comercio=10000001, producto="RCD-ENE", canal=1, kafka_ts=None, particion=0, offset=None):
    local = datetime.strptime(fecha, "%Y%m%d%H%M%S")
    after = None if op == "d" else {
        "trx_id": trx, "comercio_id": comercio, "producto_cod": producto, "canal_cod": canal,
        "valor": valor, "comision": comision, "moneda": "COP", "estado": estado,
        "codigo_respuesta": "00", "referencia": "3001234567", "documento_cliente": None,
        "fecha_trx": int(fecha), "created_at": _micros_utc(local), "updated_at": _micros_utc(local) + lsn}
    return json.dumps({
        "key": {"trx_id": trx},
        "value": {"before": {"trx_id": trx} if op == "d" else None, "after": after,
                  "source": {"lsn": lsn, "ts_ms": 0, "txId": lsn}, "op": op, "ts_ms": 0},
        "topic": "cxr_co.public.transacciones", "partition": particion,
        "offset": offset if offset is not None else lsn, "kafka_ts": kafka_ts if kafka_ts is not None else lsn})


def tombstone(trx, offset):
    return json.dumps({"key": {"trx_id": trx}, "value": None, "topic": "cxr_co.public.transacciones",
                       "partition": 0, "offset": offset, "kafka_ts": offset})


CDC = {
    ("ola_1", "2026-06-01", "cdc_20260601_0000.jsonl"): [
        evento(1, 10, "c", "APROBADA"),                                       # caso simple
        evento(2, 21, "u", "APROBADA", kafka_ts=5),                           # u llega ANTES que su c
        evento(3, 30, "c", "APROBADA"),
        evento(4, 40, "c", "APROBADA"),
        evento(5, 51, "d"), tombstone(5, 52),                                  # borrado antes que la creacion
        evento(6, 60, "c", "APROBADA", comision=None),                        # comision nula -> imputada
        evento(7, 70, "c", "APROBADA", valor="1000.00", comision="0.00", comercio=99990001, producto="TST-001"),
        evento(8, 80, "c", "APROBADA", valor="9999999999.00"),                # centinela fuera de limites
        evento(9, 90, "c", "APROBADA", comercio=10000009),                    # comercio que llega al CRM en ola 2
        evento(10, 100, "c", "APROBADA", fecha="20260601233000"),             # 23:30 local = dia siguiente UTC
        evento(11, 110, "c", "APROBADA", valor="20000.00", comision="1000.00", producto="RCG-MOV-A", canal=2,
               fecha="20260602090000"),
    ],
    ("ola_1", "2026-06-02", "cdc_20260602_0000.jsonl"): [
        evento(2, 20, "c", "PENDIENTE", kafka_ts=900),
        evento(1, 10, "c", "APROBADA"),                                       # duplicado de entrega en la misma ola
    ],
    ("ola_2", "2026-07-01", "cdc_20260701_0000.jsonl"): [
        evento(3, 30, "c", "APROBADA"),                                       # duplicado de una ola anterior
        evento(4, 41, "u", "REVERSADA"),                                      # reverso tardio de junio
        evento(5, 50, "c", "APROBADA"),                                       # creacion tardia de un borrado
        evento(12, 120, "c", "APROBADA", fecha="20260630120000"),
    ],
}

# --------------------------------------------------------------------------------------------- MX
MX_ENC = "ID_OPERACION;FOLIO;ID_COMERCIO;SKU;CANAL;MONTO;COMISION;ESTATUS;FECHA_HORA;FECHA_ACT;REFERENCIA"


def _mx(lineas, trl=None, bom=False):
    datos = [l for l in lineas]
    montos = []
    for l in datos:
        m = l.split(";")[5].replace("$", "").replace(",", "")
        montos.append(float(m) if m else 0.0)
    trl = trl or (len(datos), f"{sum(montos):.2f}")
    texto = MX_ENC + "\n" + "\n".join(datos) + f"\nTRL;{trl[0]};{trl[1]}\n"
    return ("\ufeff" + texto) if bom else texto


MX = {
    ("ola_1", "2026-06-02", "trx_mx_20260601.csv"): _mx([
        "100;F1;MX-004001;300101;TPV;100.00;5.00;APROBADA;01/06/2026 10:00:00;01/06/2026 10:00:00;5511111111",
        "101;F2;4002;300101;App;50.00;2.50;Aprobada;01/06/2026 11:00:00;01/06/2026 11:00:00;5522222222",
        "102;F3;MX-004001;300101;TPV;200.00;10.00;CANCELADA;01/06/2026 12:00:00;01/06/2026 18:00:00;5533333333",
        "103;F4;mx-004002;300101;tpv ;30.00;1.50;APROBADA;01/06/2026 13:00:00;01/06/2026 13:00:00;5544444444",
        "103;F4;MX-004002;300101;TPV;30.00;1.50;APROBADA;01/06/2026 13:00:00;01/06/2026 13:00:00;5544444444",
        "104;F5;MX-004001;300101;TPV;;5.00;APROBADA;01/06/2026 14:00:00;01/06/2026 14:00:00;5555555555",
        "105;F6;MX-004001;400203;TPV;350.00;9.00;APROBADA;01/06/2026 15:00:00;01/06/2026 15:00:00;5566666666",
        "106;F7;MX-999999;300101;TPV;100.00;5.00;APROBADA;01/06/2026 16:00:00;01/06/2026 16:00:00;5577777777",
    ]),
    # Ola 2: BOM, monto con $ y miles, fecha ISO con offset y TRL que no cuadra (declara una fila mas).
    ("ola_2", "2026-07-01", "trx_mx_20260630.csv"): _mx([
        "200;F8;MX-004001;400203;TPV;$1,024.50;9.00;APROBADA;30/06/2026 10:00:00;30/06/2026 10:00:00;5588888888",
        "201;F9;MX-004002;300101;APP;$100.00;5.00;approved;2026-06-30T09:36:11-06:00;2026-06-30T09:36:11-06:00;5599999999",
    ], trl=(3, "1224.50"), bom=True),
}

# --------------------------------------------------------------------------------------------- esperado
ESPERADO = {
    "CO-1": {"estado": "APROBADA"},
    "CO-2": {"estado": "APROBADA"},                      # gana el lsn mayor aunque llego primero
    "CO-3": {"estado": "APROBADA"},
    "CO-4": {"estado": "REVERSADA", "fecha_negocio": "2026-06-01"},
    "CO-5": {"eliminada": True, "excluir_oficial": True},
    "CO-6": {"comision_imputada": True, "comision": "380.00"},
    "CO-7": {"es_prueba": True, "excluir_oficial": True},
    "CO-8": {"excluir_oficial": True},
    "CO-9": {"comercio_en_crm": True},
    "CO-10": {"fecha_negocio": "2026-06-01"},
    "CO-11": {"canal": "APP", "linea_negocio_corporativa": "Recargas"},
    "MX-101": {"estado": "APROBADA", "comercio_id": 4002, "canal": "APP"},
    "MX-102": {"estado": "REVERSADA"},
    "MX-103": {"estado": "APROBADA", "canal": "POS"},
    "MX-105": {"producto_cod": "MX-400203", "linea_negocio_corporativa": "Recaudos"},
    "MX-106": {"es_prueba": True},
    "MX-200": {"valor": "1024.50"},
    "MX-201": {"estado": "APROBADA", "fecha_negocio": "2026-06-30"},
}
AUSENTES = ["MX-104"]          # monto nulo -> cuarentena


def escribir(raiz: str) -> str:
    def w(ruta, texto):
        os.makedirs(os.path.dirname(ruta), exist_ok=True)
        with open(ruta, "w", encoding="utf-8", newline="") as f:
            f.write(texto)

    base1 = os.path.join(raiz, "ola_1", "landing")
    w(os.path.join(base1, "catalogos/productos/version=2026-06-01/productos.json"), json.dumps(PRODUCTOS))
    w(os.path.join(base1, "catalogos/canales/canales.csv"), CANALES)
    w(os.path.join(base1, "catalogos/taxonomia/lineas_negocio_corporativas.csv"), TAXONOMIA)
    w(os.path.join(base1, "crm/comercios/snapshot_fecha=2026-06-01/comercios.csv"), CRM_OLA1)
    w(os.path.join(raiz, "ola_2", "landing", "crm/comercios/snapshot_fecha=2026-07-06/comercios.csv"), CRM_OLA2)
    for (ola, fecha, nombre), lineas in CDC.items():
        w(os.path.join(raiz, ola, "landing", f"co/core_transacciones_cdc/fecha_carga={fecha}/{nombre}"),
          "\n".join(lineas) + "\n")
    for (ola, fecha, nombre), texto in MX.items():
        w(os.path.join(raiz, ola, "landing", f"mx/plataforma_transacciones/fecha_carga={fecha}/{nombre}"), texto)
    return raiz
