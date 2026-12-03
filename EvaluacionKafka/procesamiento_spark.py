import sys
import json
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window

TOPICO = "bicing_abastecimiento_LucianoBenjamin"
BASE = "file:///tmp/evaluacion_bicing_LucianoBenjamin"
CHECKPOINT = BASE + "/checkpoint"
DATOS = BASE + "/observaciones"
SALIDA = BASE + "/indicadores"

spark = SparkSession.builder \
    .appName("Evaluacion_Kafka_B") \
    .config("spark.sql.session.timeZone", "UTC") \
    .config("spark.sql.shuffle.partitions", "3") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

esquema = StructType([
    StructField("station_id", StringType()),
    StructField("num_bikes_available", IntegerType()),
    StructField("num_docks_available", IntegerType()),
    StructField("last_reported", LongType())
])

def streaming():
    entrada = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("subscribe", TOPICO) \
        .option("startingOffsets", "earliest") \
        .load()

    estaciones = entrada.select(
        F.from_json(F.col("value").cast("string"), esquema).alias("datos"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset")
    ).select("datos.*", "kafka_partition", "kafka_offset")

    estaciones = estaciones.filter(
        F.col("station_id").isNotNull() &
        F.col("last_reported").isNotNull() &
        (F.col("num_bikes_available") >= 0)
    )

    consulta = estaciones.writeStream \
        .format("parquet") \
        .option("compression", "uncompressed") \
        .option("path", DATOS) \
        .option("checkpointLocation", CHECKPOINT) \
        .outputMode("append") \
        .trigger(processingTime="10 seconds") \
        .start()

    print("STREAMING ACTIVO:", TOPICO, flush=True)
    ultimo = -1

    try:
        while consulta.isActive:
            consulta.awaitTermination(5)
            progreso = next((p for p in reversed(consulta.recentProgress) if p["numInputRows"] > 0 and p["batchId"] > ultimo), None)

            if progreso and progreso["batchId"] != ultimo:
                ultimo = progreso["batchId"]
                print("Batch:", ultimo,
                      "| Fecha:", progreso["timestamp"],
                      "| Eventos procesados:", progreso["numInputRows"],
                      flush=True)
    except KeyboardInterrupt:
        consulta.stop()

def calcular():
    datos = spark.read.parquet(DATOS)

    print("Observaciones recibidas:", datos.count())

    ventana = Window.partitionBy("station_id").orderBy(
        F.desc("last_reported"),
        F.desc("kafka_partition"),
        F.desc("kafka_offset")
    )

    recientes = datos.withColumn(
        "orden", F.row_number().over(ventana)
    ).filter(F.col("orden") == 1).drop("orden")

    indicadores = recientes.agg(
        F.count("*").alias("total_estaciones"),
        F.count(F.when(F.col("num_bikes_available") == 0, 1))
         .alias("estaciones_sin_bicicletas"),
        F.count(F.when(F.col("num_bikes_available") > 0, 1))
         .alias("estaciones_con_bicicletas")
    ).withColumn(
        "porcentaje_estaciones_sin_bicicletas",
        F.when(
            F.col("total_estaciones") > 0,
            F.round(
                F.col("estaciones_sin_bicicletas") * 100.0 /
                F.col("total_estaciones"), 2
            )
        )
    ).withColumn(
        "fecha_calculo",
        F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss'Z'")
    ).select(
        "fecha_calculo",
        "total_estaciones",
        "estaciones_sin_bicicletas",
        "estaciones_con_bicicletas",
        "porcentaje_estaciones_sin_bicicletas"
    ).cache()

    fila = indicadores.first()

    print("INDICADORES FINALES - FORMA B")
    indicadores.show(truncate=False)

    if fila.total_estaciones == 0:
        spark.createDataFrame(
            [(json.dumps(fila.asDict()),)], ["value"]
        ).coalesce(1).write.mode("overwrite").text(SALIDA)
    else:
        indicadores.coalesce(1).write.mode("overwrite").json(SALIDA)

    print("JSON generado correctamente")

if len(sys.argv) > 1 and sys.argv[1] == "calcular":
    calcular()
else:
    streaming()

spark.stop()
