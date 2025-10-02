from pyspark.sql import SparkSession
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

spark = SparkSession.\
        builder.\
        appName("pyspark-notebook2").\
        getOrCreate()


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

query = parsed_df.writeStream.outputMode('append').format('console').option("truncate", False).start()

query.awaitTermination()

# master("spark://spark-master:7077").\
# config("spark.executor.memory", "1g").\
# config("spark.mongodb.input.uri","mongodb://mongo1:27017,mongo2:27018,mongo3:27019/Stocks.Source?replicaSet=rs0").\
# config("spark.mongodb.output.uri","mongodb://mongo1:27017,mongo2:27018,mongo3:27019/Stocks.Source?replicaSet=rs0").\
# config("spark.jars.packages", "org.mongodb.spark:mongo-spark-connector_2.12:3.0.0").\
#config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:3.2.0").\



