from pyspark.sql import SparkSession
my_spark = SparkSession \
    .builder \
    .appName("myApp") \
    .getOrCreate()

dataFrame = my_spark.read.format("mongodb").option("connection.uri", "mongodb://127.0.0.1/").option("database", "bigdata").option("collection", "processed_data").load()
dataFrame.show()