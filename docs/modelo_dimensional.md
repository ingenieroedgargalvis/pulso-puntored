# Modelo dimensional (R2.4)

Estrella para Finanzas y Comercial en el esquema `gold`. Codigo: `src/pulso/modelo.py` y
`src/pulso/sql/gold_fact_transacciones.sql`.

```mermaid
erDiagram
    fact_transacciones }o--|| dim_fecha : fecha_key
    fact_transacciones }o--|| dim_pais : pais_key
    fact_transacciones }o--|| dim_comercio : comercio_key
    fact_transacciones }o--|| dim_producto : producto_key
    fact_transacciones }o--|| dim_canal : canal_key

    fact_transacciones {
        string transaccion_id PK "CO-81000746 / MX-5200524"
        int fecha_key FK "yyyyMMdd de la fecha de negocio local"
        string pais_key FK
        string comercio_key FK "pais-comercio_id"
        string producto_key FK
        string canal_key FK
        string id_origen "degenerada"
        string canal_origen "degenerada"
        string estado "APROBADA RECHAZADA PENDIENTE REVERSADA"
        boolean es_oficial
        boolean es_efectiva
        boolean es_prueba
        boolean eliminada
        boolean comision_imputada
        string moneda
        decimal valor_local
        decimal comision_local
        timestamp fecha_hora_local
        date fecha_negocio "particion"
    }
    dim_fecha {
        int fecha_key PK
        date fecha
        int anio
        int trimestre
        int mes
        string anio_mes
        int dia
        int dia_semana "1 lunes .. 7 domingo"
        boolean es_fin_de_semana
        boolean es_dia_quincena
    }
    dim_pais {
        string pais_key PK "CO MX"
        string nombre
        string moneda
        string zona_horaria
    }
    dim_comercio {
        string comercio_sk PK "pais-comercio_id#version"
        string comercio_key "llave duradera pais-comercio_id"
        int version
        string nombre_comercial
        string segmento
        string ciudad
        string region
        string estado
        string plan_comision
        timestamp vigente_desde
        timestamp vigente_hasta "exclusivo; 9999-12-31 si es la actual"
        boolean es_actual
        boolean es_inferido "sin registro en CRM"
    }
    dim_producto {
        string producto_key PK "producto_cod o DESCONOCIDO"
        string pais
        string sku_origen
        string nombre
        string linea_negocio_origen
        string linea_negocio_corporativa
        string comision_tipo
        decimal monto_min
        decimal monto_max
    }
    dim_canal {
        string canal_key PK "POS APP WEB API DESCONOCIDO"
        string descripcion
        array codigos_origen "CO:1 MX:TPV ..."
    }
```

## Decisiones del modelo
- **Grano del hecho:** una fila por transaccion con su **estado vigente**. Es el grano que pide Finanzas
  (conteos, valor e ingreso por dia/pais/linea) y Comercial (por comercio, segmento, ciudad). Se incluyen
  todas las transacciones de silver con banderas `es_oficial`/`es_efectiva` en lugar de filtrar: Riesgo
  necesita ver reversos, rechazos y pruebas.
- **Llave global:** `transaccion_id = <pais>-<id_origen>`; unifica CO y MX sin colisiones y es estable entre
  corridas (no es un secuencial generado por el pipeline, asi un reproceso no cambia llaves).
- **Linea de negocio** vive en `dim_producto` (atributo del producto homologado a la taxonomia corporativa).
- **Canal** a nivel homologado (POS/APP/WEB/API), conformado entre paises; el codigo de origen queda como
  dimension degenerada en el hecho.
- **Comercio (SCD2, Nivel 3):** el hecho guarda la llave duradera `comercio_key`; `dim_comercio` tiene una
  fila por version con vigencia. La vista `gold.v_fact_comercio` une cada transaccion con la version vigente
  en su `fecha_hora_local` (`*_al_momento`) y con la actual (`*_actual`). Los comercios sin CRM son miembros
  inferidos (`es_inferido`). Detalle y justificacion: DECISIONES.md D-18.
- **Moneda local:** las medidas no se convierten; sumar CO + MX requiere una tabla de tasas (fuera de alcance).
- `gold.ventas_diarias` es equivalente a agregar el hecho con `es_oficial` por `fecha_key`, `pais_key` y
  `dim_producto.linea_negocio_corporativa`.

## Preguntas que este modelo NO responde
- **Historia de estados:** el hecho guarda el estado vigente, no cuando paso de APROBADA a REVERSADA ni el
  tiempo hasta el reverso (requeriria un hecho de eventos / acumulativo con `silver.co_eventos`).
- **Fecha del reverso:** el reverso cuenta en la fecha de negocio original (definicion de negocio); no se
  puede reportar "reversos ocurridos hoy" sin la historia de eventos.
- **Atributos del comercio con mas detalle que la semana:** el CRM es semanal; si un comercio cambia dos
  veces en la misma semana solo se ve el ultimo estado.
- **Clientes:** los datos personales estan hasheados; se pueden contar clientes distintos, no describirlos.
- **Totales consolidados en una sola moneda** (no hay tasas de cambio).
- **Transacciones en cuarentena:** no estan en el hecho (viven en `control.cuarentena`).
