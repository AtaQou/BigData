from pyspark.sql import *
from pyspark.sql.functions import *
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

raw_df = df.select(from_json(col("value"), json_schema).alias("data")).select("data.*")

processed_df = raw_df.groupBy("time", "link") \
    .agg(
        count("name").alias("vcount"),
        avg("speed").alias("vspeed")
    )

processed_json_df = processed_df.select(
    to_json(struct("time", "link", "vcount", "vspeed")).alias("json")
)


def write_to_mongo(batch_df, batch_id):
    batch_df.write \
        .format("mongodb") \
        .mode("append") \
        .option("connection.uri", "mongodb://127.0.0.1/") \
        .option("database", "bigdata") \
        .option("collection", "processed_data") \
        .save()


spark.conf.set("spark.sql.shuffle.partitions", "1000")

query = processed_df.writeStream \
    .outputMode("update") \
    .foreachBatch(write_to_mongo) \
    .option("checkpointLocation", "/tmp/processed_spark_checkpoint") \
    .start()

query.awaitTermination()

