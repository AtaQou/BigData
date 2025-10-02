import os
import findspark

# Set Java Home for Spark
os.environ["JAVA_HOME"] = "/Library/Java/JavaVirtualMachines/amazon-corretto-11.jdk/Contents/Home"

# Initialize PySpark
findspark.init("./spark-3.2.0-bin-hadoop3.2-scala2.13")

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, count, avg, to_json, struct, current_timestamp, date_format
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType
import shutil
shutil.rmtree('/tmp/processed_spark_checkpoint', ignore_errors=True)
shutil.rmtree('/tmp/raw_spark_checkpoint', ignore_errors=True)

# Define schema for incoming Kafka messages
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

# Initialize SparkSession with necessary dependencies
spark = SparkSession.builder \
    .appName("pyspark-notebook2") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:3.2.0,org.mongodb.spark:mongo-spark-connector_2.13:10.4.0") \
    .config("spark.mongodb.output.uri", "mongodb://127.0.0.1/bigdata") \
    .getOrCreate()

# Read stream from Kafka topic
df = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "vehicle_positions") \
    .option("startingOffsets", "earliest") \
    .option("maxOffsetsPerTrigger", 1000) \
    .option("failOnDataLoss", "false") \
    .load() \
    .select(col("value").cast("string").alias("value"))

# Parse Kafka JSON messages
# Parse JSON & cache
raw_df = df.select(from_json(col("value"), json_schema).alias("data")).select("data.*") \
    .withColumn("aggtime", current_timestamp()) \
    .withColumn("time", date_format(col("time"), "yyyy-MM-dd HH:mm:ss")) \
    .withColumn("aggtime", date_format(col("aggtime"), "yyyy-MM-dd HH:mm:ss"))
# coales(1)
# Write raw data to MongoDB (raw_data collection)
raw_query = raw_df.writeStream \
    .outputMode("append") \
    .format("mongodb") \
    .option("connection.uri", "mongodb://127.0.0.1/") \
    .option("database", "bigdata") \
    .option("collection", "raw_data") \
    .option("checkpointLocation", "/tmp/raw_spark_checkpoint") \
    .start()

# Processed data: Aggregate vehicle count and avg speed per link & time
processed_df = raw_df.groupBy("aggtime", "link") \
    .agg(
        count("name").alias("vcount"),
        avg("speed").alias("vspeed")
    ) \
    .withColumn("aggtime", date_format(col("aggtime"), "yyyy-MM-dd HH:mm:ss"))


# Function to write processed data to MongoDB
def write_to_mongo(batch_df, batch_id):
    batch_df.write \
        .format("mongodb") \
        .mode("append") \
        .option("connection.uri", "mongodb://127.0.0.1/") \
        .option("database", "bigdata") \
        .option("collection", "processed_data") \
        .save()

# Set Spark shuffle partitions
spark.conf.set("spark.sql.shuffle.partitions", "200")

# Write processed data to MongoDB (processed_data collection)
processed_query = processed_df.writeStream \
    .outputMode("update") \
    .foreachBatch(write_to_mongo) \
    .option("checkpointLocation", "/tmp/processed_spark_checkpoint") \
    .start()

# Keep both streams running
raw_query.awaitTermination()
processed_query.awaitTermination()
