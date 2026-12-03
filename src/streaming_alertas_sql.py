"""
streaming_alertas_sql.py | Alertas termicas en streaming (Kafka -> Spark SQL -> Parquet/HDFS)
Referencia: https://spark.apache.org/docs/latest/streaming/index.html

-- 1) Crear el topic (una sola vez) ----------------------------------------------
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists \
  --topic telemetria-sensores --partitions 1 --replication-factor 1 \
  --bootstrap-server kafka:29092

-- 2) Preparar HDFS (el proceso Spark corre como usuario "spark") -----------------
docker exec namenode hdfs dfs -mkdir -p /datos/alertas_termicas /checkpoints/alertas_termicas
docker exec namenode hdfs dfs -chmod -R 777 /datos /checkpoints

-- 3) Lanzar el job ----------------------------------------------------------------
docker exec -w /tmp spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  /lab-data/src/streaming_alertas_sql.py

-- 4) Enviar un evento de prueba ---------------------------------------------------
echo '{"id_envio":"ENV-9001","id_ruta":"RUTA-N01","temperatura_c":9.4,"marca_tiempo":"2026-12-01T10:15:00"}' | \
docker exec -i kafka /opt/kafka/bin/kafka-console-producer.sh \
  --topic telemetria-sensores --bootstrap-server kafka:29092
"""

from pyspark.sql import SparkSession

KAFKA_BOOTSTRAP = "kafka:29092"          # listener interno de la red Docker
TOPIC = "telemetria-sensores"
OUTPUT_PATH = "hdfs://namenode:9000/datos/alertas_termicas/"
CHECKPOINT_PATH = "hdfs://namenode:9000/checkpoints/alertas_termicas/"

spark = (
    SparkSession.builder
    .appName("streaming_alertas_sql")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# --- Unica parte en Python: lectura continua desde Kafka ----------------------
kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .load()
)
kafka_df.createOrReplaceTempView("kafka_raw")

# --- Toda la logica de negocio en Spark SQL ------------------------------------
alertas_df = spark.sql("""
    SELECT
        evento.id_envio,
        evento.id_ruta,
        evento.temperatura_c,
        evento.marca_tiempo
    FROM (
        SELECT from_json(
                   CAST(value AS STRING),
                   'id_envio STRING, id_ruta STRING, temperatura_c DOUBLE, marca_tiempo TIMESTAMP'
               ) AS evento
        FROM kafka_raw
    )
    WHERE evento.temperatura_c > 8.0
""")

# --- Persistencia: append, Parquet, checkpoint y micro-batch de 10 s ------------
query = (
    alertas_df.writeStream
    .outputMode("append")
    .format("parquet")
    .option("path", OUTPUT_PATH)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(processingTime="10 seconds")
    .start()
)

query.awaitTermination()