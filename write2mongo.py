from pyspark.sql import SparkSession, SQLContext
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

json_schema = StructType([
    StructField("name", StringType(), True),
    StructField("origin", StringType(), True),
    StructField("destination", StringType(), True),
    StructField("time", TimestampType(), True),
    StructField("link", StringType(), True),
    StructField("position", DoubleType(), True),
    StructField("spacing", DoubleType(), True),
    StructField("speed", DoubleType(), True)
])

spark = SparkSession.builder \
    .appName("pyspark-notebook2") \
    .getOrCreate()

df = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "vehicle_positions") \
    .option("startingOffsets", "earliest") \
    .option("maxOffsetsPerTrigger", 1000) \
    .load() \
    .select(col("value").cast("string").alias("value"))

parsed_df = df.select(from_json(col("value"), json_schema).alias("data")).select("data.*")

query = parsed_df.writeStream \
    .outputMode("append") \
    .format("mongodb") \
    .option("connection.uri", "mongodb://127.0.0.1/") \
    .option("database", "bigdata") \
    .option("collection", "raw_data") \
    .option("checkpointLocation", "/tmp/spark_checkpoint") \
    .start()

query.awaitTermination()
