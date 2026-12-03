-- =============================================================================
-- etl_logistica.sql  |  ETL de telemetria de envios (Spark SQL)
-- Ejecucion:  spark-sql -f sql/etl_logistica.sql
-- Referencia: https://spark.apache.org/docs/latest/sql-programming-guide.html
-- Prerrequisito: el CSV debe estar en HDFS en /datos/raw/telemetria_envios.csv
-- =============================================================================

-- -----------------------------------------------------------------------------
-- 1. Vista temporal sobre el CSV crudo en HDFS
--    (header 'true' -> primera fila como nombres de columna;
--     inferSchema 'true' -> Spark recorre el fichero para deducir los tipos)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE TEMPORARY VIEW telemetria_raw
USING csv
OPTIONS (
  path 'hdfs://namenode:9000/datos/raw/telemetria_envios.csv',
  header 'true',
  inferSchema 'true'
);

DESCRIBE telemetria_raw;

-- -----------------------------------------------------------------------------
-- 2. Tabla curada resumen_rutas: Parquet, particionada por zona
--    En un CTAS la columna de particion (zona) debe ir la ULTIMA del SELECT.
--    Al indicar LOCATION la tabla es EXTERNAL: DROP TABLE no borra los datos.
-- -----------------------------------------------------------------------------
DROP TABLE IF EXISTS resumen_rutas;

CREATE TABLE resumen_rutas
USING PARQUET
PARTITIONED BY (zona)
LOCATION 'hdfs://namenode:9000/datos/curated/resumen_rutas/'
AS
SELECT
  id_ruta,
  COUNT(*)                        AS total_envios,
  ROUND(AVG(retraso_min), 2)      AS retraso_medio_min,
  ROUND(AVG(temperatura_c), 2)    AS temp_media_c,
  zona
FROM telemetria_raw
WHERE temperatura_c IS NOT NULL
  AND retraso_min >= 0            -- equivale a excluir temperatura_c IS NULL o retraso_min < 0
GROUP BY id_ruta, zona;

-- -----------------------------------------------------------------------------
-- 3. Plan de ejecucion de la consulta de agregacion (Catalyst)
--    Optimizaciones esperables al leer el plan (ver bloque de notas al final):
--      * Column pruning       -> ReadSchema solo con id_ruta, zona, temperatura_c, retraso_min
--      * Filter pushdown      -> PushedFilters: [IsNotNull(temperatura_c), IsNotNull(retraso_min),
--                                                GreaterThanOrEqual(retraso_min,0)]
--      * InferFiltersFromConstraints -> retraso_min >= 0 implica IsNotNull(retraso_min)
--      * Agregacion en dos fases -> HashAggregate (partial) + Exchange hashpartitioning + HashAggregate (final)
--      * Constant folding / simplificacion de expresiones
-- -----------------------------------------------------------------------------
EXPLAIN EXTENDED
SELECT
  id_ruta,
  COUNT(*)                        AS total_envios,
  ROUND(AVG(retraso_min), 2)      AS retraso_medio_min,
  ROUND(AVG(temperatura_c), 2)    AS temp_media_c,
  zona
FROM telemetria_raw
WHERE temperatura_c IS NOT NULL
  AND retraso_min >= 0
GROUP BY id_ruta, zona;

-- -----------------------------------------------------------------------------
-- 4. Verificacion sobre la tabla materializada
--    (los ficheros en HDFS se comprueban fuera de spark-sql con hdfs dfs -ls -R)
-- -----------------------------------------------------------------------------
SHOW PARTITIONS resumen_rutas;

SELECT zona,
       COUNT(*)           AS rutas,
       SUM(total_envios)  AS envios
FROM resumen_rutas
GROUP BY zona
ORDER BY zona;

SELECT 'TOTAL' AS control,
       COUNT(*)           AS rutas,
       SUM(total_envios)  AS envios_validos
FROM resumen_rutas;

SELECT * FROM resumen_rutas ORDER BY zona, id_ruta LIMIT 20;