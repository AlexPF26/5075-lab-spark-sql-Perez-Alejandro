from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("AlertasEnriquecidasStreamStatic") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# 1. Cargar tabla estática Parquet y registrarla como vista temporal
catalogo_df = spark.read.parquet("hdfs://namenode:9000/datos/curated/resumen_rutas/")
catalogo_df.createOrReplaceTempView("catalogo_rutas")

# 2. Lectura en streaming desde Kafka y registro como vista temporal
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "telemetria-sensores") \
    .option("startingOffsets", "latest") \
    .load()

kafka_df.createOrReplaceTempView("kafka_raw")

# 3. Toda la lógica de negocio (parseo, filtro, LEFT JOIN y cálculos) en Spark SQL
alertas_enriquecidas = spark.sql("""
    WITH eventos_parseados AS (
        SELECT from_json(
            CAST(value AS STRING),
            'id_envio STRING, id_ruta STRING, temperatura_c DOUBLE, marca_tiempo TIMESTAMP'
        ) AS data
        FROM kafka_raw
    ),
    alertas AS (
        SELECT
            data.id_envio,
            data.id_ruta,
            data.temperatura_c,
            data.marca_tiempo
        FROM eventos_parseados
        WHERE data.temperatura_c > 8.0
    )
    SELECT
        a.id_envio,
        a.id_ruta,
        c.zona,
        a.temperatura_c,
        c.temp_media_c,
        ROUND(a.temperatura_c - c.temp_media_c, 2) AS desviacion_c,
        CASE
            WHEN a.temperatura_c >= 12.0 THEN 'CRITICA'
            ELSE 'ALTA'
        END AS nivel_alerta,
        a.marca_tiempo
    FROM alertas a
    LEFT JOIN catalogo_rutas c
        ON a.id_ruta = c.id_ruta
""")

# 4. Imprimir el plan de ejecución de Catalyst (necesario para Bloque 3 / Evidencia E3)
print("=== PLAN DE EJECUCION CATALYST (EXPLAIN EXTENDED) ===")
alertas_enriquecidas.explain(True)

# 5. Persistir en HDFS en modo append con checkpoint
query = alertas_enriquecidas.writeStream \
    .format("parquet") \
    .outputMode("append") \
    .option("path", "hdfs://namenode:9000/datos/alertas_enriquecidas/") \
    .option("checkpointLocation", "hdfs://namenode:9000/checkpoints/alertas_enriquecidas/") \
    .trigger(processingTime="10 seconds") \
    .start()

query.awaitTermination()