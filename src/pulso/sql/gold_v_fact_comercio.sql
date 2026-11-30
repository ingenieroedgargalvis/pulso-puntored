-- gold.v_fact_comercio: cada transaccion con los atributos del comercio
--   *_al_momento: version SCD2 vigente en la fecha/hora local de la transaccion (point-in-time).
--   *_actual:     version actual del comercio.
-- El hecho guarda la llave duradera (comercio_key); la version se resuelve aqui para que un cambio del CRM
-- con vigencia retroactiva no obligue a reescribir transacciones ya publicadas (DECISIONES.md D-18).
CREATE OR REPLACE VIEW {gold}.v_fact_comercio AS
SELECT
    f.*,
    h.comercio_sk,
    h.version           AS version_al_momento,
    h.segmento          AS segmento_al_momento,
    h.ciudad            AS ciudad_al_momento,
    h.region            AS region_al_momento,
    h.estado            AS estado_al_momento,
    h.plan_comision     AS plan_al_momento,
    a.nombre_comercial  AS nombre_comercial,
    a.segmento          AS segmento_actual,
    a.ciudad            AS ciudad_actual,
    a.region            AS region_actual,
    a.estado            AS estado_actual,
    a.plan_comision     AS plan_actual,
    COALESCE(a.es_inferido, TRUE) AS comercio_inferido
FROM {gold}.fact_transacciones f
LEFT JOIN {gold}.dim_comercio h
       ON h.comercio_key = f.comercio_key
      AND f.fecha_hora_local >= h.vigente_desde
      AND f.fecha_hora_local <  h.vigente_hasta
LEFT JOIN {gold}.dim_comercio a
       ON a.comercio_key = f.comercio_key
      AND a.es_actual
