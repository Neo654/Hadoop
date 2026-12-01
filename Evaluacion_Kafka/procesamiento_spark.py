from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, LongType

spark = SparkSession.builder.appName("EvaluacionKafka_Citybikes").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.parquet.compression.codec", "uncompressed")

BASE = "/tmp/evaluacion_kafka"

# Esquema explicito de los mensajes JSON
schema = StructType([
    StructField("station_id", StringType()),
    StructField("num_bikes_available", IntegerType()),
    StructField("num_docks_available", IntegerType()),
    StructField("last_reported", LongType()),
    StructField("capturado_en", StringType()),
])

# 1) Structured Streaming: Kafka -> parquet, con checkpoint propio
raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribe", "citybikes_stations")
       .option("startingOffsets", "earliest")
       .load())

parsed = (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("d"))
          .select("d.*"))

query = (parsed.writeStream.format("parquet")
         .option("path", BASE + "/raw")
         .option("checkpointLocation", BASE + "/checkpoint")
         .trigger(once=True)
         .start())
query.awaitTermination()

# 2) Indicadores: solo la observacion mas reciente de cada estacion
obs = spark.read.parquet(BASE + "/raw")
validas = obs.filter(F.col("num_bikes_available").isNotNull() &
                     F.col("num_docks_available").isNotNull())

w = Window.partitionBy("station_id").orderBy(F.col("capturado_en").desc(),
                                             F.col("last_reported").desc())
ultima = validas.withColumn("rn", F.row_number().over(w)).filter(F.col("rn") == 1)

ind = ultima.agg(
    F.countDistinct("station_id").alias("estaciones_analizadas"),
    F.sum("num_bikes_available").alias("total_bicicletas_disponibles"),
    F.sum("num_docks_available").alias("total_espacios_libres"),
)
ind = (ind
       .withColumn("porcentaje_ocupacion",
                   F.round(F.col("total_bicicletas_disponibles") /
                           (F.col("total_bicicletas_disponibles") + F.col("total_espacios_libres")) * 100, 2))
       .withColumn("fecha_hora_calculo", F.current_timestamp().cast("string"))
       .select("fecha_hora_calculo", "estaciones_analizadas",
               "total_bicicletas_disponibles", "total_espacios_libres",
               "porcentaje_ocupacion"))

print("Observaciones totales leidas:", obs.count())
print("Estaciones distintas:", obs.select("station_id").distinct().count())
ind.show(truncate=False)

# 3) JSON con los indicadores (un solo archivo)
ind.coalesce(1).write.mode("overwrite").json(BASE + "/indicadores_json")
