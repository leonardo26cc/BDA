from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("alertas-termicas").getOrCreate()

kafka = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "telemetria-sensores")
    .option("startingOffsets", "earliest")
    .load()
)
kafka.selectExpr("CAST(value AS STRING) AS value").createOrReplaceTempView("kafka_raw")

alertas = spark.sql("""
    SELECT envio.id_envio, envio.id_ruta, envio.temperatura_c, envio.marca_tiempo
    FROM (
        SELECT from_json(value, 'id_envio STRING, id_ruta STRING, temperatura_c DOUBLE, marca_tiempo TIMESTAMP') AS envio
        FROM kafka_raw
    )
    WHERE envio.temperatura_c > 8.0
""")

(
    alertas.writeStream.format("parquet")
    .outputMode("append")
    .option("path", "hdfs://namenode:9000/datos/alertas_termicas/")
    .option("checkpointLocation", "hdfs://namenode:9000/checkpoints/alertas_termicas/")
    .trigger(processingTime="10 seconds")
    .start()
    .awaitTermination()
)
