# Misión de Refuerzo: Cuarentena de Datos, Enriquecimiento Stream-Static y Optimización de Joins en Spark SQL

**Equipo:** Alejandro Pérez y Carlos García

---

## Bloque 1: Capa de Cuarentena e Integridad Batch (Evidencia E1)

Para evitar la pérdida de trazabilidad al descartar registros corruptos, implementamos el script `sql/auditoria_calidad.sql` siguiendo el patrón de cuarentena (*quarantine / bad records*) en pipelines ETL, que aísla los datos anómalos para su auditoría en lugar de eliminarlos silenciosamente [1]. A partir de la vista temporal `telemetria_raw` sobre `/datos/raw/telemetria_envios.csv`, se aíslan todos los envíos con `temperatura_c IS NULL OR retraso_min < 0` en formato columnar Parquet [2] dentro de `/datos/cuarentena/batch_rechazados/`, clasificando el origen de la anomalía mediante `CASE WHEN` (`MULTIPLE`, `TEMP_NULA` o `RETRASO_NEGATIVO`).

![CAP E1](evidencias/E1.png)

**Resultados verificados en E1:**
- **KPI de integridad:** Sobre un total de **500** registros leídos, **450** son válidos y **50** han sido derivados a cuarentena, obteniendo un **90.00 %** de integridad (`Time taken: 0.751 seconds`).
- **Persistencia en HDFS:** El comando `hdfs dfs -ls /datos/cuarentena/batch_rechazados/` confirma la escritura correcta mediante el marcador `_SUCCESS` y el fichero columnar `part-00000-...snappy.parquet` de **4.126 bytes**.

---

## Bloque 2: Enriquecimiento Stream-Static en Tiempo Real (Evidencia E2)

Dentro de `src/streaming_enriquecido_sql.py` se aplica el patrón híbrido de Spark SQL: se carga la tabla estática curada `/datos/curated/resumen_rutas/` como vista temporal `catalogo_rutas` y el flujo continuo de Kafka (`telemetria-sensores`) como `kafka_raw`. Toda la lógica (deserialización JSON con `from_json`, filtro `temperatura_c > 8.0`, `LEFT JOIN` stream-static por `id_ruta` [3], cálculo de `desviacion_c` y clasificación de `nivel_alerta` en `CRITICA` si `>= 12.0` o `ALTA` en caso contrario) se resuelve en `spark.sql()`, persistiendo en modo `append` en `/datos/alertas_enriquecidas/` con `checkpointLocation` en `/checkpoints/alertas_enriquecidas/` para garantizar tolerancia a fallos y recuperación de estado (*offsets* y *commits*) ante reinicios [4].

![CAP E2](evidencias/E2.png)

**Validación de eventos en E2:**
- `ENV-201` (`RUTA-S01`, zona `Sur`): `9.5 °C`, desviación de `+4.68 °C` respecto a la media histórica (`4.82 °C`) -> **`ALTA`**.
- `ENV-202` (`RUTA-N01`, zona `Norte`): `13.4 °C`, desviación de `+8.22 °C` (`5.18 °C` media) -> **`CRITICA`**.
- `ENV-203` (`RUTA-C01`, zona `Centro`): `10.1 °C`, desviación de `+4.69 °C` (`5.41 °C` media) -> **`ALTA`**.
- `ENV-105` (`R-FANTASMA`): `12.8 °C`, con `zona = NULL` y `desviacion_c = NULL` -> **`CRITICA`**. Esto demuestra que el uso de `LEFT JOIN` evita perder alertas críticas procedentes de rutas no catalogadas o telemetría anómala [3].

---

## Bloque 3: Auditoría de Optimización en Catalyst y Spark Web UI (Evidencia E3)

![CAP E3](evidencias/E3.png)

### ¿Ha aplicado Catalyst un `BroadcastHashJoin` sobre `catalogo_rutas`? ¿Por qué es preferible frente a un `SortMergeJoin` en streaming?
Al invocar `explain(True)` antes de `writeStream.start()`, el optimizador Catalyst [5] muestra el esquema resuelto de la vista estática `catalogo_rutas` y advierte de que los planes físicos de fuentes streaming se materializan únicamente al arrancar el flujo, deshabilitando además *Adaptive Query Execution* (AQE), ya que AQE no está soportado en consultas de Structured Streaming [6]. Al ejecutarse cada micro-lote, dado que `catalogo_rutas` es muy inferior al umbral por defecto `spark.sql.autoBroadcastJoinThreshold` (10 MB), Catalyst aplica automáticamente un **`BroadcastHashJoin`** [6].

En un entorno de streaming, `BroadcastHashJoin` es estrictamente preferible frente a `SortMergeJoin` por dos motivos clave [6]:
1. **Eliminación del Shuffle sobre el flujo continuo:** Un `SortMergeJoin` obligaría a redistribuir por red (`Exchange hashpartitioning`) y ordenar ambos lados del cruce en cada micro-lote, disparando la latencia y el tráfico de red.
2. **Cruce local en memoria:** Con `BroadcastHashJoin`, la tabla estática pequeña se difunde una vez a la memoria de los ejecutores, permitiendo que cada tarea cruce localmente los eventos de Kafka sin movimiento de datos entre nodos.

### Comparativa de Shuffle Read/Write y Stages frente a la práctica anterior
- **Práctica anterior (`streaming_alertas_sql`):** Al ser un flujo *stateless* sin cruces, cada micro-lote se resolvía en **1 único Job** y **1 Stage** (`MicroBatchScan -> Filter -> Project -> WholeStageCodegen`) en **1 s**, con **0 B** de *Shuffle Read/Write* [7]. En cambio, el pipeline Batch (`GROUP BY` en `etl_logistica.sql`) sí provocaba un `Exchange hashpartitioning` de 200 particiones.
- **Misión de refuerzo (`AlertasEnriquecidasStreamStatic`):** En la pestaña `SQL/DataFrame` de la Spark Web UI [7], cada micro-lote (`batch = 0, 1, 2`) tarda **2 s** y genera **2 Jobs** (`[1][2]`, `[3][4]`, `[5][6]`). El Job adicional corresponde a la lectura y difusión de la tabla estática `catalogo_rutas`, lo que añade un sobrecoste mínimo (~1 s) pero mantiene el **Shuffle del stream en 0 B**, evitando el coste de red de un `SortMergeJoin`.

---

## Referencias (Estilo IEEE)

[1] Databricks, "Handle bad records and files," *Databricks Documentation*, 2026. https://docs.databricks.com/en/ingestion/bad-records.html  
[2] Apache Software Foundation, "Apache Parquet Documentation – Overview," *Apache Parquet*, 2026. https://parquet.apache.org/docs/overview/  
[3] Apache Software Foundation, "Structured Streaming Programming Guide – Stream-static Joins," *Apache Spark Documentation*, 2026https://spark.apache.org/docs/latest/streaming/apis-on-dataframes-and-datasets.html#stream-static-joins  
[4] Apache Software Foundation, "Structured Streaming Programming Guide – Fault Tolerance Semantics," *Apache Spark Documentation*, 2026. https://spark.apache.org/docs/latest/streaming/fault-tolerance-semantics.html  
[5] M. Armbrust *et al.*, "Spark SQL: Relational Data Processing in Spark," en *Proc. ACM SIGMOD Int. Conf. Management of Data (SIGMOD '15)*, Melbourne, Australia, 2015, pp. 1383–1394. https://doi.org/10.1145/2723372.2742797  
[6] Apache Software Foundation, "Spark SQL, DataFrames and Datasets Guide – Performance Tuning," *Apache Spark Documentation*, 2026. https://spark.apache.org/docs/latest/sql-performance-tuning.html  
[7] Apache Software Foundation, "Web UI Monitoring and Instrumentation," *Apache Spark Documentation*, 2026.  https://spark.apache.org/docs/latest/web-ui.html
