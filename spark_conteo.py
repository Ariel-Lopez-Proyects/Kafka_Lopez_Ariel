import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

version = pyspark.__version__
scala = "2.13" if version.startswith("4") else "2.12"
paquete_kafka = f"org.apache.spark:spark-sql-kafka-0-10_{scala}:{version}"

spark = (
    SparkSession.builder.appName("conteo_alertas_por_sensor")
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
    .option("startingOffsets", "earliest")
    .load()
)

alertas = (
    crudo.selectExpr("CAST(value AS STRING) AS json")
    .select(from_json(col("json"), esquema).alias("d"))
    .select("d.*")
)

conteo = alertas.groupBy("sensor_id").count()

consulta = (
    conteo.writeStream.outputMode("complete")
    .format("console")
    .trigger(processingTime="5 seconds")
    .start()
)

consulta.awaitTermination()
