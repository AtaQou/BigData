import os
import findspark

# Set Java Home for Spark
# os.environ["JAVA_HOME"] = "/Library/Java/JavaVirtualMachines/amazon-corretto-11.jdk/Contents/Home"

# Initialize PySpark
findspark.init("./spark-3.2.0-bin-hadoop3.2-scala2.13")

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, count, avg, current_timestamp, date_format
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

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
    .appName("KafkaConsoleStream") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:3.2.0") \
    .getOrCreate()

# Read stream from Kafka topic
df = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "vehicle_positions") \
    .option("startingOffsets", "earliest") \
    .option("maxOffsetsPerTrigger", 1000) \
    .load() \
    .select(col("value").cast("string").alias("value"))

# Parse Kafka JSON messages
parsed_df = df.select(from_json(col("value"), json_schema).alias("data")).select("data.*") \
    .withColumn("aggtime", current_timestamp()) \
    .withColumn("time", date_format(col("time"), "yyyy-MM-dd HH:mm:ss")) \
    .withColumn("aggtime", date_format(col("aggtime"), "yyyy-MM-dd HH:mm:ss"))

raw_query = parsed_df.writeStream.outputMode('append').format('console').option("truncate", False).start()

# Processed data: Aggregate vehicle count and avg speed per link & time
processed_df = parsed_df.groupBy("aggtime", "link") \
    .agg(
        count("name").alias("vcount"),
        avg("speed").alias("vspeed")
    ) \
    .withColumn("aggtime", date_format(col("aggtime"), "yyyy-MM-dd HH:mm:ss"))

# Write processed data to console
processed_query = processed_df.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", "false") \
    .start()

# Keep the stream running
raw_query.awaitTermination()
processed_query.awaitTermination()

# master("spark://spark-master:7077").\
# config("spark.executor.memory", "1g").\
# config("spark.mongodb.input.uri","mongodb://mongo1:27017,mongo2:27018,mongo3:27019/Stocks.Source?replicaSet=rs0").\
# config("spark.mongodb.output.uri","mongodb://mongo1:27017,mongo2:27018,mongo3:27019/Stocks.Source?replicaSet=rs0").\
# config("spark.jars.packages", "org.mongodb.spark:mongo-spark-connector_2.12:3.0.0").\
#config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:3.2.0").\



