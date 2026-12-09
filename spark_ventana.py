import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, from_json, round as redondear, to_timestamp, window
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

version = pyspark.__version__
scala = "2.13" if version.startswith("4") else "2.12"
paquete_kafka = f"org.apache.spark:spark-sql-kafka-0-10_{scala}:{version}"

spark = (
    SparkSession.builder.appName("temperatura_media_por_ventana")
    .config("spark.jars.packages", paquete_kafka)
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

esquema = StructType([
    StructField("sensor_id", StringType()),
    StructField("temperatura", DoubleType()),
    StructField("timestamp", StringType()),
])

crudo = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "alertas-criticas")
    .option("startingOffsets", "latest")
    .load()
)

alertas = (
    crudo.selectExpr("CAST(value AS STRING) AS json")
    .select(from_json(col("json"), esquema).alias("d"))
    .select("d.*")
    .withColumn("momento", to_timestamp(col("timestamp")))
)

por_ventana = (
    alertas.withWatermark("momento", "30 seconds")
    .groupBy(window(col("momento"), "30 seconds", "10 seconds"), col("sensor_id"))
    .agg(redondear(avg("temperatura"), 2).alias("temp_media"))
)

consulta = (
    por_ventana.writeStream.outputMode("update")
    .format("console")
    .option("truncate", "false")
    .option("numRows", "50")
    .trigger(processingTime="10 seconds")
    .start()
)

consulta.awaitTermination()
