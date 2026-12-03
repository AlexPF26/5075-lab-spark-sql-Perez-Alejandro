# Laboratorio Spark SQL y Streaming

Guía de despliegue y ejecución del laboratorio de Big Data con Docker Compose, HDFS, Apache Spark, Kafka y PostgreSQL. Los comandos se muestran para una terminal Bash desde la raíz del repositorio; las rutas de archivos son relativas a esa ubicación.

## Arquitectura en Docker

El entorno definido en `docker/docker-compose.yml` levanta estos servicios:

| Servicio | Función | Acceso desde el host |
| --- | --- | --- |
| NameNode y DataNode | Almacenamiento distribuido HDFS | NameNode UI: <http://localhost:50070> |
| Kafka (KRaft) | Mensajería de telemetría | `localhost:9092` |
| Spark Master y Worker | Ejecución de Spark SQL y Spark Streaming | Master UI: <http://localhost:8080>; Worker UI: <http://localhost:8081> |
| PostgreSQL DWH | Base relacional para datos de ventas | `localhost:5433` (base/usuario/contraseña: `dwh`) |
| Adminer | Administración web de PostgreSQL | <http://localhost:8082> |


## Despliegue

Desde la raíz del repositorio:

```bash
docker compose -f docker/docker-compose.yml up -d
```

 La red interna de Docker permite a los contenedores comunicarse mediante sus nombres; por ejemplo, Spark accede a Kafka por `kafka:29092` y a HDFS por `hdfs://namenode:9000`.

## ETL batch con Spark SQL

El ETL lee el CSV de telemetría desde HDFS, descarta registros sin temperatura o con retraso negativo, agrupa por ruta y zona y materializa `resumen_rutas` como Parquet particionado por zona.

### 1. Preparar HDFS y cargar el CSV

```bash
docker cp docker/telemetria_envios.csv namenode:/tmp/telemetria_envios.csv
docker exec namenode hdfs dfs -mkdir -p /datos/raw /datos/curated
docker exec namenode hdfs dfs -put -f /tmp/telemetria_envios.csv /datos/raw/
docker exec namenode hdfs dfs -ls /datos/raw
```

### 2. Ejecutar el script SQL

```bash
docker cp sql/etl_logistica.sql spark-master:/tmp/etl_logistica.sql
docker exec -it spark-master /opt/spark/bin/spark-sql \
  --master spark://spark-master:7077 \
  -f /tmp/etl_logistica.sql
```

El script crea la vista temporal `telemetria_raw`, ejecuta `EXPLAIN EXTENDED` y crea la tabla externa `resumen_rutas` en `hdfs://namenode:9000/datos/curated/resumen_rutas/`. Al ser una tabla externa, eliminar su definición no borra los ficheros de datos.

### 3. Comprobar el resultado

```bash
docker exec namenode hdfs dfs -ls -R /datos/curated/
```

## Alertas térmicas con Kafka y Spark Streaming

La aplicación `src/streaming_alertas_sql.py` consume mensajes JSON del topic `telemetria-sensores`. Spark SQL conserva eventos con `temperatura_c > 8.0` y los escribe en formato Parquet en HDFS en modo `append`, en micro-lotes de 10 segundos. El checkpoint queda en `/checkpoints/alertas_termicas/` para recuperar el progreso de la consulta.

### 1. Crear el topic y preparar HDFS

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists \
  --topic telemetria-sensores --partitions 1 --replication-factor 1 \
  --bootstrap-server kafka:29092

docker exec namenode hdfs dfs -mkdir -p /datos/alertas_termicas /checkpoints/alertas_termicas
docker exec namenode hdfs dfs -chmod -R 777 /datos /checkpoints
```

El permiso amplio se empleó para que el usuario `spark` pudiera escribir en las rutas HDFS del laboratorio. En un entorno compartido o productivo se deben configurar permisos más restrictivos.

### 2. Lanzar el proceso

```bash
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  /lab-data/src/streaming_alertas_sql.py
```

El Compose monta `docker/lab-data` como `/lab-data` en Spark. Por ello, antes de lanzar el comando hay que colocar el script en esa carpeta compartida. Desde la raíz del repositorio:

```bash
mkdir -p docker/lab-data/src
cp src/streaming_alertas_sql.py docker/lab-data/src/
```

`--packages` incorpora el conector Kafka compatible con Spark 3.5.3 y Scala 2.12. La primera ejecución necesita acceso a Maven para descargarlo. La consulta permanece activa hasta detenerla con `Ctrl+C`.

### 3. Enviar un evento de prueba

Con el proceso Streaming en marcha, abre otra terminal y envía un evento que supere el umbral:

```bash
echo '{"id_envio":"ENV-9001","id_ruta":"RUTA-N01","temperatura_c":9.4,"marca_tiempo":"2026-12-01T10:15:00"}' | \
  docker exec -i kafka /opt/kafka/bin/kafka-console-producer.sh \
  --topic telemetria-sensores --bootstrap-server kafka:29092
```

El productor lee mensajes JSON desde la entrada estándar. Para inspeccionar la salida:

```bash
docker exec namenode hdfs dfs -ls -R /datos/alertas_termicas/
```

## PostgreSQL y datos de ventas

Al primer arranque, PostgreSQL ejecuta `docker/dwh/init/01_init.sql`, crea la tabla `ventas` y carga `docker/dwh/init/ventas.csv`. El puerto del host es `5433`; dentro de la red Docker, el servicio se llama `postgres-dwh` y escucha en `5432`. Adminer está disponible en <http://localhost:8082> (servidor `postgres-dwh`, usuario y contraseña `dwh`). Los scripts de inicialización solo se ejecutan cuando el directorio de datos de PostgreSQL está vacío; `down -v` lo elimina.

## Comandos de referencia

| Comando | Uso |
| --- | --- |
| `docker compose -f docker/docker-compose.yml up -d` | Levanta los servicios en segundo plano. |
| `docker compose -f docker/docker-compose.yml ps` | Muestra su estado. |
| `docker compose -f docker/docker-compose.yml down` | Detiene y elimina contenedores, conserva volúmenes. |
| `docker compose -f docker/docker-compose.yml down -v` | También elimina los volúmenes persistentes. |
| `docker cp origen contenedor:/ruta` | Copia un archivo desde el host a un contenedor. |
| `docker exec -it contenedor bash` | Abre una terminal interactiva en el contenedor. |
| `hdfs dfs -mkdir -p /ruta` | Crea una ruta HDFS, incluidos sus directorios intermedios. |
| `hdfs dfs -put archivo /ruta` | Sube un archivo a HDFS. |
| `hdfs dfs -ls -R /ruta` | Lista recursivamente el contenido de una ruta HDFS. |
| `spark-sql --master spark://spark-master:7077 -f archivo.sql` | Ejecuta un fichero SQL en el clúster Spark. |
| `spark-submit --master spark://spark-master:7077 ...` | Envía una aplicación al clúster Spark. |

Los comandos `hdfs dfs` de esta tabla se ejecutan dentro de un contenedor Hadoop, por ejemplo con `docker exec namenode hdfs dfs ...`.

## Conclusiones técnicas

- **ETL y optimización:** el plan físico observado usa agregación `HashAggregate` parcial y final, con un `Exchange` entre ambas fases. Spark reduce columnas mediante *column pruning* y aplica filtros de nulidad y de retraso antes de agregar; el informe registra los filtros empujados al lector CSV.
- **Formato analítico:** Parquet particionado por `zona` organiza los datos curados para consultas posteriores y permite localizar los ficheros por partición en HDFS.
- **Streaming desacoplado:** Kafka recibe la telemetría y Spark Structured Streaming procesa los mensajes en micro-lotes. El checkpoint en HDFS guarda el progreso y el resultado append en Parquet facilita la consulta de las alertas.
- **Recursos del laboratorio:** el entorno está pensado para una máquina de aula. En la evidencia del streaming se registró un micro-lote que tardó más que el intervalo de 10 segundos; el intervalo es una frecuencia objetivo y la latencia real depende de los recursos y del trabajo de cada lote.
- **Persistencia y ciclo de vida:** los volúmenes Docker mantienen el estado entre reinicios. Borrarlos con `down -v` reinicia HDFS, Kafka y PostgreSQL, por lo que debe reservarse para reconstruir el laboratorio desde cero.