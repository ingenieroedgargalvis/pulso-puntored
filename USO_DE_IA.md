# Uso de IA

## Herramienta
- **Kiro** (IDE con asistente de IA, modelo seleccionado automaticamente) en modo agente, trabajando sobre el repositorio local.

## Para que se uso
| Actividad | Que hizo la IA | Que decidi / verifique yo |
|---|---|---|
| Lectura del enunciado | Extraer el texto del PDF y resumir requerimientos por nivel | Alcance (3 niveles, version de entrega + version detallada) |
| Entorno | Proponer Docker (Python 3.11, JDK 17, PySpark 3.5.3, Delta 3.2.1) y escribir Dockerfile / docker-compose | Eleccion de Docker frente a Windows nativo; verificacion con `scripts/smoke_spark.py` |
| Perfilado | Escribir `scripts/perfilado*.py` (Python estandar) y resumir sus salidas | Revisar los hallazgos; se corrigio un hallazgo (R4, `actualizado_en`) tras una segunda medicion |
| Decisiones de negocio | Proponer opciones con trade-offs | Aprobar: archivo truncado publicado como incompleto (D-07), homologacion de lineas MX (D-08) |
| Codigo del pipeline | Generar los modulos de `src/pulso`, el SQL de gold y las consultas R1.5 | Ejecutar el pipeline de punta a punta y contrastar cifras con el perfilado independiente |
| Nivel 2 | Proponer y codificar silver incremental (recalculo por llaves afectadas + MERGE), gold por fechas, modelo estrella y pruebas con landing sintetica | Elegir la prueba automatizada (opcion 1); ejecutar pytest y `verificar_incremental.py` con datos reales (6 tablas identicas) |
| Nivel 3 | Codificar SCD2, vista historica, alertas y redactar DISENO.md | Escoger los escenarios E y D; revisar resultados del SCD2 y de las alertas |
| Documentacion | Redactar README, DECISIONES, HALLAZGOS, arquitectura | Revision del contenido |

## Fuentes externas
- Documentacion oficial de Apache Spark 3.5 (funciones SQL, `_metadata` de fuentes de archivo) y Delta Lake 3.2 (`saveAsTable`, `replaceWhere`, `MERGE`).
- Documentacion de Debezium (semantica de `op`, `source.lsn` y tombstones).

## Errores del codigo generado que se detectaron y corrigieron
Registrados en DECISIONES.md (registro de incidencias). Todos se encontraron contrastando cifras o con pruebas:
- Cache de Spark reutilizada entre olas (bandera `comercio_en_crm` desactualizada): 2.038 vs 600 reales.
- Dos corridas simultaneas sobre el mismo volumen (se agrego un candado de corrida).
- Cambios de silver que no llegaban a gold si la corrida se bloqueaba (`control.gold_pendiente`).
- Umbral de cuarentena ruidoso en lotes pequenos (`cuarentena_min_registros`).
- Hallazgo R4 del perfilado (`actualizado_en`) inicialmente mal interpretado y corregido tras medirlo.

## Control de calidad sobre lo generado
- Toda cifra de `HALLAZGOS_CALIDAD.md` sale de un script versionado en `scripts/` con su salida en `docs/detallado/`.
- Las cifras de gold se contrastan con el calculo independiente de `scripts/perfilado_impacto.py` (Python puro, sin Spark).
