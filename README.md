# Pipeline logístico con Spark SQL

Práctica del módulo 5075: ETL por lotes desde HDFS y alertas térmicas desde Kafka. El CSV original se conserva en `datos/`.

## Entorno

Desde la raíz del proyecto:

```powershell
docker compose -f compose.yml up -d
docker compose -f compose.yml ps
```

Kafka usa `localhost:9092`, HDFS `hdfs://namenode:9000`, Spark Master `spark://spark-master:7077`, la Spark Master UI `http://localhost:8080` y la UI de una aplicación activa `http://localhost:4040`.

## Batch

Crear las rutas HDFS e ingerir el CSV:

```powershell
docker exec lab05-namenode hdfs dfs -mkdir -p /datos/raw /datos/curated /datos/alertas_termicas /checkpoints/alertas_termicas
docker exec lab05-namenode hdfs dfs -put -f /workspace/datos/telemetria_envios.csv /datos/raw/
```

Ejecutar el ETL Spark SQL:

```powershell
docker exec lab05-namenode hdfs dfs -rm -r -f /datos/curated/resumen_rutas
docker exec lab05-spark-master /opt/spark/bin/spark-sql --master spark://spark-master:7077 --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 --conf spark.driver.memory=512m --conf spark.executor.instances=1 --conf spark.executor.memory=512m --conf spark.executor.cores=1 --conf spark.hadoop.fs.defaultFS=hdfs://namenode:9000 --conf spark.hadoop.dfs.replication=1 -f /workspace/sql/etl_logistica.sql
docker exec lab05-namenode hdfs dfs -ls -R /datos/curated/resumen_rutas
```

`etl_logistica.sql` crea la vista CSV, excluye temperaturas nulas y retrasos negativos, agrega por ruta y zona, guarda Parquet particionado por zona y muestra `EXPLAIN EXTENDED`. En esta ejecución, de 500 filas quedaron 450 y se generaron 13 agregados en las cinco zonas. Catalyst podó columnas, empujó filtros a la lectura CSV y usó `Exchange hashpartitioning(id_ruta, zona)` para el shuffle de la agregación.

## Streaming

Crear el topic y arrancar la consulta en una terminal:

```powershell
docker exec lab05-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic telemetria-sensores --partitions 3 --replication-factor 1
docker exec -it lab05-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 --conf spark.jars.ivy=/tmp/spark-ivy --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 --conf spark.driver.memory=512m --conf spark.executor.instances=1 --conf spark.executor.memory=512m --conf spark.executor.cores=1 --conf spark.hadoop.fs.defaultFS=hdfs://namenode:9000 --conf spark.hadoop.dfs.replication=1 /workspace/src/streaming_alertas_sql.py
```

En otra terminal, abrir el productor Kafka:

```powershell
docker exec -it lab05-kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic telemetria-sensores
```

Enviar estos seis JSON, pulsando Enter después de cada uno:

```json
{"id_envio":"LAB-001","id_ruta":"RUTA-A","temperatura_c":4.2,"marca_tiempo":"2026-12-01T17:05:00Z"}
{"id_envio":"LAB-002","id_ruta":"RUTA-A","temperatura_c":9.4,"marca_tiempo":"2026-12-01T17:05:05Z"}
{"id_envio":"LAB-003","id_ruta":"RUTA-B","temperatura_c":6.1,"marca_tiempo":"2026-12-01T17:05:10Z"}
{"id_envio":"LAB-004","id_ruta":"RUTA-B","temperatura_c":10.7,"marca_tiempo":"2026-12-01T17:05:15Z"}
{"id_envio":"LAB-005","id_ruta":"RUTA-C","temperatura_c":2.8,"marca_tiempo":"2026-12-01T17:05:20Z"}
{"id_envio":"LAB-006","id_ruta":"RUTA-C","temperatura_c":7.9,"marca_tiempo":"2026-12-01T17:05:25Z"}
```

Detener la consulta con Ctrl+C. Mientras está detenida, iniciar otro productor y enviar dos alertas:

```json
{"id_envio":"LAB-007","id_ruta":"RUTA-D","temperatura_c":9.2,"marca_tiempo":"2026-12-01T17:06:00Z"}
{"id_envio":"LAB-008","id_ruta":"RUTA-D","temperatura_c":15.4,"marca_tiempo":"2026-12-01T17:06:05Z"}
```

Volver a ejecutar `spark-submit` con el mismo checkpoint. Consultar el resultado y el checkpoint:

```powershell
docker exec lab05-namenode hdfs dfs -ls -R /datos/alertas_termicas
docker exec lab05-namenode hdfs dfs -ls -R /checkpoints/alertas_termicas
docker exec lab05-spark-master /opt/spark/bin/spark-sql --master spark://spark-master:7077 --conf spark.driver.host=spark-master --conf spark.driver.bindAddress=0.0.0.0 --conf spark.driver.memory=512m --conf spark.executor.instances=1 --conf spark.executor.memory=512m --conf spark.executor.cores=1 --conf spark.hadoop.fs.defaultFS=hdfs://namenode:9000 --conf spark.hadoop.dfs.replication=1 -e 'SELECT COUNT(*) FROM parquet.`hdfs://namenode:9000/datos/alertas_termicas`'
```

El checkpoint mantiene los offsets procesados al reiniciar. Las alertas que llegaron mientras Spark estaba detenido se incorporan al Parquet al reanudar la misma consulta [2], [3]. La prueba base produce cuatro alertas. En la sesión usada para capturar evidencias se añadieron mensajes con identificadores distintos; la salida actual contiene 12 alertas únicas y el checkpoint registra los lotes hasta el 6.

## Análisis

El filtro de calidad elimina filas incompletas o con retraso imposible antes de agregar. La agregación por ruta y zona requiere redistribuir filas por clave (shuffle); Parquet particionado por zona facilita lecturas posteriores de una zona concreta. Catalyst permite comprobar en el plan físico el filtrado y la agregación [1].

En streaming, Spark lee Kafka como fuente, expone el valor JSON en `kafka_raw` y aplica parseo y filtro en SQL. La UI de la aplicación muestra el DAG, la línea temporal, las tareas y las métricas de shuffle [4]. El informe con evidencias y capturas está en [`docs/informe_evidencias.pdf`](docs/informe_evidencias.pdf).

## Referencias

[1] Apache Software Foundation, “Spark SQL, DataFrames and Datasets Guide,” *Spark 3.5.6 Documentation*. [Online]. Available: https://spark.apache.org/docs/3.5.6/sql-programming-guide.html.

[2] Apache Software Foundation, “Structured Streaming Programming Guide,” *Spark 3.5.6 Documentation*. [Online]. Available: https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html.

[3] Apache Software Foundation, “Structured Streaming + Kafka Integration Guide (Kafka broker version 0.10.0 or higher),” *Spark 3.5.6 Documentation*. [Online]. Available: https://spark.apache.org/docs/3.5.6/structured-streaming-kafka-integration.html.

[4] Apache Software Foundation, “Web UI,” *Spark 3.5.6 Documentation*. [Online]. Available: https://spark.apache.org/docs/3.5.6/web-ui.html.
